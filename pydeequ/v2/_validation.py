# -*- coding: utf-8 -*-
"""Argument checks shared by the PyDeequ 2.0 builders."""

from __future__ import annotations

from typing import Dict, List, Mapping, Sequence


def column_names(param: str, value: Sequence[str]) -> List[str]:
    """
    Return `value` as a list of names.

    A plain string is also a sequence of strings (its characters), so without this
    check `areComplete("name")` would send the columns n, a, m and e.

    Raises:
        TypeError: if `value` is a single string
    """
    if isinstance(value, str):
        raise TypeError(f"{param} takes a list of strings, not a string; use [{value!r}]")
    return list(value)


def predefined_type_names(types: Mapping[str, object]) -> Dict[str, str]:
    """
    Return `types` with each value as a type name.

    Values can be type names such as "Integral", or enum members whose value is a
    type name, such as pydeequ 1.x `DataTypeInstances.Integral`.

    Raises:
        TypeError: if a column or a type isn't a string or a string-valued enum member
    """
    names = {}
    for column, dtype in types.items():
        name = getattr(dtype, "value", dtype)
        if not isinstance(column, str) or not isinstance(name, str):
            raise TypeError(
                "predefined types map column names to type names such as 'Integral'; "
                f"got {column!r}: {dtype!r}"
            )
        names[column] = name
    return names
