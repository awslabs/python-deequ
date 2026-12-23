# -*- coding: utf-8 -*-
"""
Spark helper functions for PyDeequ v2.

This module provides helper functions for working with Spark Connect,
including compatibility shims for different Spark versions.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from google.protobuf import any_pb2

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession
    from pyspark.sql.connect.plan import LogicalPlan


def dataframe_from_plan(plan: "LogicalPlan", session: "SparkSession") -> "DataFrame":
    """
    Create a DataFrame from a LogicalPlan, handling Spark version differences.

    Spark 3.x uses DataFrame.withPlan(plan, session)
    Spark 4.x uses DataFrame(plan, session)

    Args:
        plan: LogicalPlan to create DataFrame from
        session: SparkSession

    Returns:
        DataFrame wrapping the plan
    """
    from pyspark.sql.connect.dataframe import DataFrame as ConnectDataFrame

    if hasattr(ConnectDataFrame, "withPlan"):
        # Spark 3.x
        return ConnectDataFrame.withPlan(plan, session=session)

    # Spark 4.x
    return ConnectDataFrame(plan, session)


def require_connect_dataframe(df: "DataFrame", spark: "SparkSession") -> None:
    """
    Check that `df` is a Spark Connect DataFrame from the same session as `spark`.

    The runner serializes `df`'s plan and executes it in `spark`'s session. A plan
    from another session can resolve names such as temp views against the wrong
    data without any error, so mismatched sessions are rejected here.

    Raises:
        TypeError: if `df` is not a Spark Connect DataFrame
        ValueError: if `df` belongs to a different Spark Connect session
    """
    from pyspark.sql.connect.dataframe import DataFrame as ConnectDataFrame

    if not isinstance(df, ConnectDataFrame):
        raise TypeError(
            "pydeequ.v2 runs over Spark Connect and needs a DataFrame from a Spark "
            "Connect session (SparkSession.builder.remote(...)); got "
            f"{type(df).__module__}.{type(df).__name__}. For classic sessions, use the "
            "pydeequ 1.x API."
        )
    if df.sparkSession.session_id != spark.session_id:
        raise ValueError(
            "The DataFrame belongs to a different Spark Connect session than the one "
            "the runner was built with; build the runner with df.sparkSession."
        )


def serialize_relation(df: "DataFrame", spark: "SparkSession") -> bytes:
    """
    Serialize `df`'s plan as a spark.connect.Relation, the form the Deequ plugin reads.

    `plan()` builds the Relation directly. `to_proto()` would wrap it in a Plan, and
    pyspark 4.1 can move a large plan into a compressed field and leave `root` empty.
    """
    return df._plan.plan(spark._client).SerializeToString()


def create_deequ_plan(extension: any_pb2.Any) -> "LogicalPlan":
    """
    Create a LogicalPlan subclass for Deequ that properly integrates with PySpark.

    We dynamically import and subclass LogicalPlan to avoid import issues
    when Spark Connect is not available.

    Args:
        extension: Protobuf Any message containing the Deequ operation

    Returns:
        LogicalPlan instance for the Deequ operation
    """
    import pyspark.sql.connect.proto as spark_proto
    from pyspark.sql.connect.plan import LogicalPlan

    class _DeequExtensionPlan(LogicalPlan):
        """
        Custom LogicalPlan for Deequ operations via Spark Connect.

        This plan wraps our protobuf message as a Relation extension,
        which is sent to the server and handled by DeequRelationPlugin.
        """

        def __init__(self, ext: any_pb2.Any):
            # Pass None as child - this is a leaf node
            super().__init__(child=None)
            self._extension = ext

        def plan(self, session) -> spark_proto.Relation:
            """Return the Relation proto for this plan."""
            rel = self._create_proto_relation()
            rel.extension.CopyFrom(self._extension)
            return rel

        def __repr__(self) -> str:
            return "DeequExtensionPlan"

    return _DeequExtensionPlan(extension)


__all__ = [
    "dataframe_from_plan",
    "create_deequ_plan",
    "require_connect_dataframe",
    "serialize_relation",
]
