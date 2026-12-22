# PyDeequ 2.0 (beta): Spark Connect API reference

PyDeequ 2.0 runs Deequ on a Spark Connect server through `pydeequ.v2`. See the
README section "PyDeequ 2.0 (beta, Spark Connect)" for setup. This page covers
the API, migrating from 1.x, and troubleshooting.

## API reference

### Predicates (replace lambdas)

```python
from pydeequ.v2.predicates import eq, gt, gte, lt, lte, between

check.hasSize(eq(3))              # size == 3
check.hasCompleteness("col", gte(0.9))  # completeness >= 0.9
check.hasMean("value", between(10, 20)) # 10 <= mean <= 20
```

| Predicate | Description | Example |
|-----------|-------------|---------|
| `eq(v)` | Equal to v | `eq(1.0)` |
| `gt(v)` | Greater than v | `gt(0)` |
| `gte(v)` | Greater than or equal | `gte(0.9)` |
| `lt(v)` | Less than v | `lt(100)` |
| `lte(v)` | Less than or equal | `lte(1.0)` |
| `between(a, b)` | Between a and b (inclusive) | `between(0, 1)` |

### Analyzers

```python
from pydeequ.v2.verification import AnalysisRunner
from pydeequ.v2.analyzers import (
    Size, Completeness, Mean, Sum, Minimum, Maximum,
    StandardDeviation, ApproxCountDistinct, Distinctness,
    Uniqueness, Entropy, Correlation
)

result = (AnalysisRunner(spark)
    .onData(df)
    .addAnalyzer(Size())
    .addAnalyzer(Completeness("name"))
    .addAnalyzer(Mean("age"))
    .run())

result.show()
```

### Constraint Methods

| Method | Description |
|--------|-------------|
| `hasSize(predicate)` | Check total row count |
| `isComplete(column)` | Check column has no nulls |
| `hasCompleteness(column, predicate)` | Check completeness ratio |
| `areComplete(columns)` | Check multiple columns have no nulls |
| `isUnique(column)` | Check column values are unique |
| `hasUniqueness(columns, predicate)` | Check uniqueness ratio |
| `hasDistinctness(columns, predicate)` | Check distinctness ratio |
| `hasMin(column, predicate)` | Check minimum value |
| `hasMax(column, predicate)` | Check maximum value |
| `hasMean(column, predicate)` | Check mean value |
| `hasSum(column, predicate)` | Check sum |
| `hasStandardDeviation(column, predicate)` | Check standard deviation |
| `hasApproxCountDistinct(column, predicate)` | Check approximate distinct count |
| `hasCorrelation(col1, col2, predicate)` | Check correlation between columns |
| `hasEntropy(column, predicate)` | Check entropy |
| `hasApproxQuantile(column, quantile, predicate)` | Check approximate quantile |
| `satisfies(expression, name, predicate)` | Custom SQL expression |
| `hasPattern(column, pattern, predicate)` | Check regex pattern match ratio |
| `containsEmail(column, predicate)` | Check email format ratio |
| `containsCreditCardNumber(column, predicate)` | Check credit card format ratio |
| `isNonNegative(column)` | Check all values >= 0 |
| `isPositive(column)` | Check all values > 0 |

### Column Profiler

Profile column distributions and statistics across your dataset:

```python
from pydeequ.v2.profiles import ColumnProfilerRunner, KLLParameters

# Basic profiling
profiles = (ColumnProfilerRunner(spark)
    .onData(df)
    .run())

profiles.show()

# Advanced profiling with options
profiles = (ColumnProfilerRunner(spark)
    .onData(df)
    .restrictToColumns(["id", "name", "age"])      # Profile specific columns
    .withLowCardinalityHistogramThreshold(100)     # Generate histograms for low-cardinality columns
    .withKLLProfiling()                            # Enable KLL sketch for approximate quantiles
    .setKLLParameters(KLLParameters(
        sketch_size=2048,
        shrinking_factor=0.64,
        num_buckets=100
    ))
    .run())
```

**Profile Result Schema:**

| Column | Type | Description |
|--------|------|-------------|
| `column` | STRING | Column name |
| `completeness` | DOUBLE | Non-null ratio (0.0-1.0) |
| `approx_distinct_values` | LONG | Approximate cardinality |
| `data_type` | STRING | Detected data type |
| `is_data_type_inferred` | BOOLEAN | Whether type was inferred |
| `type_counts` | STRING | JSON of type distribution (string columns only) |
| `histogram` | STRING | JSON histogram (low cardinality only) |
| `mean` | DOUBLE | Mean (numeric columns only) |
| `minimum` | DOUBLE | Minimum value (numeric only) |
| `maximum` | DOUBLE | Maximum value (numeric only) |
| `sum` | DOUBLE | Sum (numeric only) |
| `std_dev` | DOUBLE | Standard deviation (numeric only) |
| `approx_percentiles` | STRING | JSON percentiles (numeric columns, with `withKLLProfiling()` only) |
| `kll_buckets` | STRING | JSON KLL buckets (if enabled) |

### Constraint Suggestions

Auto-generate data quality constraints based on your data:

```python
from pydeequ.v2.suggestions import ConstraintSuggestionRunner, Rules

# Basic suggestion generation
suggestions = (ConstraintSuggestionRunner(spark)
    .onData(df)
    .addConstraintRules(Rules.DEFAULT)
    .run())

suggestions.show(truncate=False)

# Advanced usage with train/test evaluation. EXTENDED already contains
# DEFAULT; adding both returns each DEFAULT suggestion twice.
suggestions = (ConstraintSuggestionRunner(spark)
    .onData(df)
    .addConstraintRules(Rules.EXTENDED)
    .restrictToColumns(["id", "status", "score"])
    .useTrainTestSplitWithTestsetRatio(0.2, seed=42)  # Evaluate suggestions on test set
    .run())
```

**Available Rule Sets:**

| Rule Set | Description |
|----------|-------------|
| `Rules.DEFAULT` | Completeness, type, categorical range, non-negative |
| `Rules.STRING` | String length constraints (min/max length) |
| `Rules.NUMERICAL` | Numeric constraints (min, max, mean, stddev) |
| `Rules.COMMON` | Uniqueness for approximately unique columns |
| `Rules.EXTENDED` | DEFAULT, STRING, NUMERICAL and COMMON combined |

**Suggestion Result Schema:**

| Column | Type | Description |
|--------|------|-------------|
| `column_name` | STRING | Column the constraint applies to |
| `constraint_name` | STRING | The suggested constraint, e.g. `CompletenessConstraint(Completeness(id,None,None))` |
| `current_value` | STRING | Current metric value |
| `description` | STRING | Human-readable description |
| `suggesting_rule` | STRING | Rule that generated this |
| `code_for_constraint` | STRING | Deequ (Scala) code for the constraint |
| `evaluation_status` | STRING | "Success" or "Failure" (if train/test enabled) |
| `evaluation_metric_value` | DOUBLE | Metric value on test set |

## Migrating from 1.x

**Import changes:**
```python
# Before (1.x)
from pydeequ.checks import Check, CheckLevel
from pydeequ.verification import VerificationSuite

# After (2.0)
from pydeequ.v2.checks import Check, CheckLevel
from pydeequ.v2.verification import VerificationSuite
from pydeequ.v2.predicates import eq, gte, between
```

**Lambda to predicate:**
```python
# Before (1.x)
check.hasSize(lambda x: x == 3)
check.hasCompleteness("col", lambda x: x >= 0.9)

# After (2.0)
check.hasSize(eq(3))
check.hasCompleteness("col", gte(0.9))
```

**Signature changes:**

- Parameters that take several columns or values take a list, and a plain string
  raises `TypeError`: `areComplete(["a", "b"])`, `isContainedIn("c", ["x", "y"])`.
- `isPrimaryKey(column, additional_columns=(), hint=None)` takes the other key
  columns as a list. The 1.x call `isPrimaryKey("id", "line_no")` becomes
  `isPrimaryKey("id", ["line_no"])`.
- `hasPattern(column, pattern, assertion=None, hint=None)` has no `name`
  parameter, so a positional 1.x `name` argument now sets `hint`.
- `VerificationSuite` runs checks only and has no `addAnalyzer`; compute
  metrics with `AnalysisRunner`.
- The constraint suggestion runner has no KLL options; KLL doesn't change
  suggestions.

**1.x checks not in 2.0:** `areAnyComplete`, `haveAnyCompleteness`,
`hasDataType`, `hasHistogramValues`, `hasMutualInformation`,
`hasNumberOfDistinctValues` and `kllSketchSatisfies`.

**Profiler changes:**
```python
# Before (1.x) - returns Python object
from pydeequ.profiles import ColumnProfilerRunner
result = ColumnProfilerRunner(spark).onData(df).run()
for col, profile in result.profiles.items():
    print(profile)

# After (2.0) - returns DataFrame
from pydeequ.v2.profiles import ColumnProfilerRunner
result = ColumnProfilerRunner(spark).onData(df).run()
result.show()
```

**Suggestions changes:**
```python
# Before (1.x) - returns Python object
from pydeequ.suggestions import ConstraintSuggestionRunner, DEFAULT
result = ConstraintSuggestionRunner(spark).onData(df).addConstraintRule(DEFAULT()).run()
print(result)

# After (2.0) - returns DataFrame
from pydeequ.v2.suggestions import ConstraintSuggestionRunner, Rules
result = ConstraintSuggestionRunner(spark).onData(df).addConstraintRules(Rules.DEFAULT).run()
result.show()
```

---

## Troubleshooting

### Server won't start
1. Check Java version: `java -version` (must be Java 17, not 21+)
2. Check port availability: `lsof -i :15002`
3. Check logs: `tail -f $SPARK_HOME/logs/spark-*-SparkConnectServer-*.out`

### Connection refused
Ensure the Spark Connect server is running:
```bash
ps aux | grep SparkConnectServer
```

### ClassNotFoundException: DeequRelationPlugin
Ensure the Deequ JAR is correctly specified in `--jars` when starting the server.

### UnsupportedOperationException: sun.misc.Unsafe not available
This error occurs when using Java 21+ with Spark 3.5. Use Java 17 instead:
```bash
export JAVA_HOME=/path/to/java17
```

### ModuleNotFoundError: No module named 'distutils'
pyspark 3.5 imports `distutils`, which Python 3.12 removed. `pip install "pydeequ[connect]" "pyspark[connect]==3.5.7"` installs setuptools on 3.12+; otherwise:
```bash
pip install setuptools
```
