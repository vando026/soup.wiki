## Simple Random Sample: Estimation

This page demonstrates how to estimate population quantities for a simple
random sample (SRS) using the `SRS` class from `soup`. 

### Agricultural demo data

This first demo shows how to estimate means (proportions), totals, and ratios
from a simple random sample (SRS) design using agricultural data.  To estimate
means and totals, I use the  column `acres92`, which  is the number of acres
for 300 farms randomly sampled in 1992. To estimate proportions,  I create a
    column where acres > 200,000 are coded as a  1 otherwise 0. The total
    number of farms in the census is 3078.

```scala 
import org.apache.spark.sql.{SparkSession, DataFrame, Column}
import org.apache.spark.sql.functions._
import conviva.soup.Design._

val spark = SparkSession.builder
  .master("local[*]")
  .getOrCreate
// spark: SparkSession = org.apache.spark.sql.SparkSession@79ab203b

// use test dataset for demo
val path = "./soup/src/test/data"
// path: String = "./soup/src/test/data"

// read in the data
val agdat = spark.read
  .option("inferSchema", "true")
  .option("header", "true")
  .csv(s"$path/agsrs2.csv")
  .select(
    col("acres92"),
    col("acres87"),
    when(col("acres92") < 2e5, 1).otherwise(0).alias("lt200k")
  )
  .withColumn("N", lit(3078.0))
// agdat: DataFrame = [acres92: int, acres87: int ... 2 more fields]
agdat.limit(5).show
// +-------+-------+------+------+
// |acres92|acres87|lt200k|     N|
// +-------+-------+------+------+
// | 175209| 179311|     1|3078.0|
// | 138135| 145104|     1|3078.0|
// |  56102|  59861|     1|3078.0|
// | 199117| 220526|     1|3078.0|
// |  89228| 105586|     1|3078.0|
// +-------+-------+------+------+
//
```

### SRS class

The `SRS` class takes a `DataFrame` and a `Column` representing the population size (`popSize`) as arguments. 

```scala 
SRS(dat = agdat, popSize = col("N"))
```

The sampling weights (w = N/n) are computed using the sample size of the data (n = `smpSize`) and the population size (N = `popSize`). You can override this computation by providing your own weight as an argument, which must be a constant `lit(weight)`. A finite population correction (FPC) factor will also be calculated. For confidence intervals, shown later, the default alpha value is 0.05. You can inspect these values like so:

```scala
val srs = SRS(agdat, popSize = col("N"), weights = lit(3078/300))
// srs: SRS = SRS(
//   [acres92: int, acres87: int ... 2 more fields],
//   N,
//   10,
//   null,
//   0.05
// )
srs.fpc 
// res1: Column = (1 - (smpSize / popSize)) 
srs.alpha
// res2: Double = 0.05
```

Given an `SRS` instance with the given parameters, you can estimate the mean of a
quantity using `svymean`


Estimate the total using `svytotal`:
```scala
srs.svymean(y = col("acres92"))
// res3: DataFrame = [strata: int, yest: double ... 7 more fields]
```

Estimate the total using `svytotal`:
```scala
srs.svytotal(y = col("acres92"))
// res4: DataFrame = [strata: int, yest: double ... 7 more fields]
```

The `svymean` method also works for proportions:

```scala
srs.svymean(y = col("lt200k"))
// res5: DataFrame = [strata: int, yest: double ... 7 more fields]
```

To estimate the ratio, use the `svyratio` method. 


```scala 
srs.svyratio(num = col("acres92"), den = col("acres87"))
// res6: DataFrame = [strata: int, yest: double ... 7 more fields]
```

### Estimates by strata

To estimate means (proportions) or totals by strata, pass an argument to the
`strata` parameter. To demonstrate, I read in agricultural data stratified by
region. 

```scala 
val agstrat = spark.read
  .option("inferSchema", "true")
  .option("header", "true")
  .csv(s"$path/agstrat.csv")
  .withColumn("N", 
    when(col("region") === "NE", 220.0)
    .when(col("region") === "NC", 1054.0)
    .when(col("region") === "S", 1382.0)
    .when(col("region") === "W", 422.0))
// agstrat: DataFrame = [county: string, state: string ... 4 more fields]
```

Now pass the argument to `strata`:

```scala
val tsrs = SRS(agstrat, popSize = col("N"), strata = col("region"))
// tsrs: SRS = SRS(
//   [county: string, state: string ... 4 more fields],
//   N,
//   null,
//   region,
//   0.05
// )
```

And call `svymean` or `svytotal`:

```scala
tsrs.svymean(col("acres92"))
// res7: DataFrame = [strata: string, yest: double ... 7 more fields]
tsrs.svytotal(col("acres92"))
// res8: DataFrame = [strata: string, yest: double ... 7 more fields]
```

