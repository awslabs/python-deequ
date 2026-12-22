# -*- coding: utf-8 -*-
"""
Column Profiler for Deequ Spark Connect.

This module provides column profiling capabilities that analyze DataFrame columns
to compute statistics like completeness, data type distribution, and optional
KLL sketch-based quantile estimation.

Example usage:
    from pyspark.sql import SparkSession
    from pydeequ.v2.profiles import ColumnProfilerRunner, KLLParameters

    spark = SparkSession.builder.remote("sc://localhost:15002").getOrCreate()

    # Basic profiling
    profiles = (ColumnProfilerRunner(spark)
        .onData(df)
        .run())

    # With KLL profiling for quantile estimation
    profiles = (ColumnProfilerRunner(spark)
        .onData(df)
        .withKLLProfiling()
        .setKLLParameters(KLLParameters(sketch_size=2048))
        .run())

    profiles.show()  # Result is a DataFrame with one row per column
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Dict, Mapping, Optional, Sequence

from google.protobuf import any_pb2

from pydeequ.v2._validation import column_names, predefined_type_names
from pydeequ.v2.proto import deequ_connect_pb2 as proto
from pydeequ.v2.spark_helpers import (
    create_deequ_plan,
    dataframe_from_plan,
    require_connect_dataframe,
    serialize_relation,
)

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession


@dataclass
class KLLParameters:
    """
    Parameters for KLL sketch-based quantile estimation.

    KLL sketches provide memory-efficient approximate quantile computation
    for numeric columns.

    Attributes:
        sketch_size: Size of the KLL sketch (default: 2048)
        shrinking_factor: Factor for sketch compaction (default: 0.64)
        num_buckets: Number of histogram buckets for distribution (default: 100,
            Deequ's default and the pydeequ 1.x value)
    """

    sketch_size: int = 2048
    shrinking_factor: float = 0.64
    num_buckets: int = 100

    def to_proto(self) -> proto.KLLParameters:
        """Convert to protobuf message."""
        return proto.KLLParameters(
            sketch_size=self.sketch_size,
            shrinking_factor=self.shrinking_factor,
            number_of_buckets=self.num_buckets,
        )


class ColumnProfilerRunner:
    """
    Entry point for running column profiling.

    ColumnProfilerRunner analyzes DataFrame columns to compute statistics
    including completeness, data type, distinct values, and optionally
    KLL sketches for numeric columns.

    Example:
        profiles = (ColumnProfilerRunner(spark)
            .onData(df)
            .restrictToColumns(["col1", "col2"])
            .withKLLProfiling()
            .run())
    """

    def __init__(self, spark: "SparkSession"):
        """
        Create a new ColumnProfilerRunner.

        Args:
            spark: SparkSession (can be either local or Spark Connect)
        """
        self._spark = spark

    def onData(self, df: "DataFrame") -> "ColumnProfilerRunBuilder":
        """
        Specify the DataFrame to profile.

        Args:
            df: DataFrame to profile

        Returns:
            ColumnProfilerRunBuilder for method chaining
        """
        require_connect_dataframe(df, self._spark)
        return ColumnProfilerRunBuilder(self._spark, df)


class ColumnProfilerRunBuilder:
    """
    Builder for configuring and executing a column profiling run.

    This class collects profiling options and executes the profiling
    when run() is called.
    """

    def __init__(self, spark: "SparkSession", df: "DataFrame"):
        """
        Create a new ColumnProfilerRunBuilder.

        Args:
            spark: SparkSession
            df: DataFrame to profile
        """
        self._spark = spark
        self._df = df
        self._restrict_to_columns: Optional[Sequence[str]] = None
        self._low_cardinality_threshold: Optional[int] = None
        self._enable_kll: bool = False
        self._kll_parameters: Optional[KLLParameters] = None
        self._predefined_types: Optional[Dict[str, str]] = None

    def restrictToColumns(self, columns: Sequence[str]) -> "ColumnProfilerRunBuilder":
        """
        Restrict profiling to specific columns.

        Args:
            columns: List of column names to profile

        Returns:
            self for method chaining
        """
        self._restrict_to_columns = column_names("columns", columns)
        return self

    def withLowCardinalityHistogramThreshold(
        self, threshold: int
    ) -> "ColumnProfilerRunBuilder":
        """
        Set threshold for computing histograms.

        Columns with distinct values <= threshold will have histograms computed.

        Args:
            threshold: Maximum distinct values for histogram computation

        Returns:
            self for method chaining
        """
        self._low_cardinality_threshold = threshold
        return self

    def withKLLProfiling(self) -> "ColumnProfilerRunBuilder":
        """
        Enable KLL sketch profiling for numeric columns.

        KLL sketches provide approximate quantile estimation.

        Returns:
            self for method chaining
        """
        self._enable_kll = True
        return self

    def setKLLParameters(self, params: KLLParameters) -> "ColumnProfilerRunBuilder":
        """
        Set KLL sketch parameters.

        Args:
            params: KLLParameters configuration

        Returns:
            self for method chaining
        """
        self._kll_parameters = params
        return self

    def setPredefinedTypes(
        self, types: Mapping[str, object]
    ) -> "ColumnProfilerRunBuilder":
        """
        Set predefined data types for columns.

        This overrides automatic type inference for specified columns.

        Args:
            types: Dictionary mapping column names to type names: Deequ's names
                   ("String", "Integral", "Fractional", "Boolean", "Unknown", as in the
                   profile's data_type column), the aliases "Integer", "Int", "Long",
                   "Double", "Float" and "Bool", or pydeequ 1.x DataTypeInstances members

        Returns:
            self for method chaining

        Raises:
            TypeError: if a column or type isn't a string or a DataTypeInstances member
        """
        self._predefined_types = predefined_type_names(types)
        return self

    def run(self) -> "DataFrame":
        """
        Execute the profiling and return results as a DataFrame.

        The result DataFrame contains columns:
        - column: Column name
        - completeness: Non-null ratio (0.0-1.0)
        - approx_distinct_values: Approximate cardinality
        - data_type: Detected/provided type
        - is_data_type_inferred: Whether type was inferred
        - type_counts: JSON string of type counts
        - histogram: JSON string of histogram (or null)
        - mean, minimum, maximum, sum, std_dev: Numeric stats (null for non-numeric)
        - approx_percentiles: JSON array of percentiles (null if not computed)
        - kll_buckets: JSON string of KLL buckets (null if KLL disabled)

        Returns:
            DataFrame with profiling results (one row per column)

        Raises:
            RuntimeError: If the Deequ plugin is not available on the server
        """
        # Build the protobuf message
        profiler_msg = self._build_profiler_message()

        # V2 only supports Spark Connect
        return self._run_via_spark_connect(profiler_msg)

    def _build_profiler_message(self) -> proto.DeequColumnProfilerRelation:
        """Build the protobuf profiler message."""
        msg = proto.DeequColumnProfilerRelation()

        # Set column restrictions
        if self._restrict_to_columns:
            msg.restrict_to_columns.extend(self._restrict_to_columns)

        # Set histogram threshold (presence-based; a threshold <= 0 is sent as
        # is and turns histograms off)
        if self._low_cardinality_threshold is not None:
            msg.low_cardinality_histogram_threshold = self._low_cardinality_threshold

        # Set KLL profiling. When enabled, always send concrete parameters;
        # the server requires them (defaults come from KLLParameters()).
        msg.enable_kll_profiling = self._enable_kll
        if self._enable_kll:
            params = self._kll_parameters or KLLParameters()
            msg.kll_parameters.CopyFrom(params.to_proto())

        # Set predefined types
        if self._predefined_types:
            for col, dtype in self._predefined_types.items():
                msg.predefined_types[col] = dtype

        return msg

    def _run_via_spark_connect(
        self, msg: proto.DeequColumnProfilerRelation
    ) -> "DataFrame":
        """Execute profiling via Spark Connect plugin."""
        msg.input_relation = serialize_relation(self._df, self._spark)

        # Wrap our Deequ message in a google.protobuf.Any
        extension = any_pb2.Any()
        extension.Pack(msg, type_url_prefix="type.googleapis.com")

        # Create a proper LogicalPlan subclass with the extension
        plan = create_deequ_plan(extension)

        # Create DataFrame from the plan (handles Spark 3.x vs 4.x)
        return dataframe_from_plan(plan, self._spark)


# Export all public symbols
__all__ = [
    "ColumnProfilerRunner",
    "ColumnProfilerRunBuilder",
    "KLLParameters",
]
