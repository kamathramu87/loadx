from __future__ import annotations

from dataclasses import dataclass, field

from loadx.exceptions import BusinessKeysEmptyError, ConfigurationError

DEFAULT_OPERATION_COLUMN = "op"

# Internal column marking delete records. The prefix keeps it apart from user columns.
COL_IS_DELETE = "_loadx_is_delete"


@dataclass(frozen=True)
class CDCOperations:
    """Values of the operation column and what each one means.

    Values are compared as text, ignoring case and surrounding spaces, so numeric
    codes are written as strings. The defaults cover Debezium (`c`, `r`, `u`, `d`),
    AWS DMS (`I`, `U`, `D`), Delta change data feed (`update_postimage` and so on)
    and the plain words. A value listed nowhere is rejected, never skipped.

    Attributes:
        upsert: Insert and update records, which must hold the complete new row.
        delete: Delete records. Only their keys and sequence columns are used.
        ignore: Records to skip, such as the row as it was before an update.

    Example:
        ```python
        from loadx import CDCOperations

        # SQL Server: 1 delete, 2 insert, 3 row before update, 4 row after update
        CDCOperations(upsert=("2", "4"), delete=("1",), ignore=("3",))
        ```
    """

    upsert: tuple[str, ...] = (
        "i",
        "insert",
        "c",
        "create",
        "r",
        "read",
        "u",
        "update",
        "update_postimage",
    )
    delete: tuple[str, ...] = ("d", "delete")
    ignore: tuple[str, ...] = ("update_preimage",)

    def __post_init__(self) -> None:
        for name in ("upsert", "delete", "ignore"):
            values = getattr(self, name)
            if isinstance(values, str):
                raise ConfigurationError(
                    f"CDCOperations.{name} must be a tuple of values, got {values!r}"
                )
            normalized = tuple(str(v).strip().lower() for v in values)
            object.__setattr__(self, name, normalized)
        groups = [set(self.upsert), set(self.delete), set(self.ignore)]
        known = set().union(*groups)
        repeated = sorted(v for v in known if sum(v in g for g in groups) > 1)
        if repeated:
            raise ConfigurationError(
                f"CDCOperations lists values with more than one meaning: {repeated}"
            )


@dataclass(frozen=True)
class CDCFeed:
    """Which columns of a change feed play which role."""

    business_keys: list[str]
    sequence_columns: list[str]
    operation_column: str = DEFAULT_OPERATION_COLUMN
    operations: CDCOperations = field(default_factory=CDCOperations)
    non_copy_fields: list[str] = field(default_factory=list)

    def __post_init__(self) -> None:
        if not self.business_keys:
            raise BusinessKeysEmptyError
        if not self.sequence_columns:
            raise ConfigurationError("sequence_columns cannot be empty")
        roles = [*self.business_keys, *self.sequence_columns, self.operation_column]
        repeated = sorted({c for c in roles if roles.count(c) > 1})
        if repeated:
            raise ConfigurationError(
                "business_keys, sequence_columns and operation_column must be "
                f"different columns, repeated: {repeated}"
            )
        dropped = [c for c in roles if c in self.non_copy_fields]
        if dropped:
            raise ConfigurationError(
                "non_copy_fields cannot include business keys, sequence columns or "
                f"the operation column: {dropped}"
            )

    @classmethod
    def create(
        cls,
        business_keys: list[str] | str,
        sequence_columns: list[str] | str,
        operation_column: str,
        operations: CDCOperations | None,
        non_copy_fields: list[str] | None,
    ) -> CDCFeed:
        """Accept single column names and fill in defaults."""
        return cls(
            business_keys=_as_list(business_keys),
            sequence_columns=_as_list(sequence_columns),
            operation_column=operation_column,
            operations=operations or CDCOperations(),
            non_copy_fields=non_copy_fields or [],
        )


def _as_list(columns: list[str] | str) -> list[str]:
    return [columns] if isinstance(columns, str) else list(columns)
