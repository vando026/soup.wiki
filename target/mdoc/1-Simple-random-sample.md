## Simple Random Sample: Estimation

This page demonstrates how to estimate population quantities for a simple
random sample (SRS) using the `Simple` object from `soup`. 

### Agricultural data

This first demo shows how to estimate means, proportions and totals from a
simple random sample (SRS) design using agricultural data.  To estimate means
and totals, I use the  column `acres92`, which  is the number of acres for 300
farms randomly sampled in 1992. To estimate proportions,  I create a column
where acres > 200,000 are coded as a  1 otherwise 0. The total number of farms
in the census is 3078.



```scala 
import org.apache.spark.sql.{SparkSession, DataFrame, Column}
import org.apache.spark.sql.functions._
import conviva.soup.Design._

val spark = SparkSession.builder
  .master("local[*]")
  .getOrCreate
// spark: SparkSession = org.apache.spark.sql.SparkSession@3b75ad65

// use test dataset for demo
val path = "./soup/src/test/data"
// path: String = "./soup/src/test/data"

// read in the data
val sdat = spark.read
  .option("inferSchema", "true")
  .option("header", "true")
  .csv(s"$path/agsrs.csv")
  .select(
    col("acres92"),
    when(col("acres92") < 2e5, 1).otherwise(0).alias("lt200k")
  )
  .withColumn("N", lit(3078.0))
// sdat: DataFrame = [acres92: int, lt200k: int ... 1 more field]
sdat.show
// +-------+------+------+
// |acres92|lt200k|     N|
// +-------+------+------+
// | 175209|     1|3078.0|
// | 138135|     1|3078.0|
// |  56102|     1|3078.0|
// | 199117|     1|3078.0|
// |  89228|     1|3078.0|
// |  96194|     1|3078.0|
// |  57253|     1|3078.0|
// | 210692|     0|3078.0|
// |  78498|     1|3078.0|
// | 219444|     0|3078.0|
// | 122871|     1|3078.0|
// | 313232|     0|3078.0|
// | 136309|     1|3078.0|
// | 352322|     0|3078.0|
// | 236222|     0|3078.0|
// | 168879|     1|3078.0|
// | 235290|     0|3078.0|
// | 119514|     1|3078.0|
// | 647446|     0|3078.0|
// | 234781|     0|3078.0|
// +-------+------+------+
// only showing top 20 rows
//
```

The `SRS` class takes a `DataFrame` and a `Column` representing the population size (`popSize`) as arguments. 

```scala 
SRS(sdat, popSize = col("N"))
// res1: SRS = SRS(
//   [acres92: int, lt200k: int ... 1 more field],
//   N,
//   null,
//   null,
//   0.05
// )
```

The sampling weights (w = N/n) are computed using the sample size of the data (n = `smpSize`) and the population size (N = `popSize`). You can override this computation by providing your own weight as an argument, which must be a constant `lit(weight)`.


```scala 
SRS(sdat, popSize = col("N"), weights = lit(3078/300))
// res2: SRS = SRS(
//   [acres92: int, lt200k: int ... 1 more field],
//   N,
//   10,
//   null,
//   0.05
// )
```

The 
variance of `acres92`  with the finite population correction (FPC) factor. You
can specify any column name, but you must make sure you pass a column called
`N`, which represents the population total.

```scala
val srs = SRS(sdat, popSize = col("N"))
// srs: SRS = SRS(
//   [acres92: int, lt200k: int ... 1 more field],
//   N,
//   null,
//   null,
//   0.05
// )
```

The `Simple` class is used to obtain estimates from a SRS design. To
compute either the estimated mean or total, use the `svymean` and `svytotal` methods respectively. 

```scala
val acr92mean = srs.svymean(y = col("acres92"))
// acr92mean: DataFrame = [strata: int, yest: double ... 7 more fields]
acr92mean.show
// +------+-----------------+------------------+------------------+------------------+-----+------------------+-------+-------+
// |strata|             yest|               yse|                lb|                ub|   df|             tstat|smpSize|popSize|
// +------+-----------------+------------------+------------------+------------------+-----+------------------+-------+-------+
// |     1|297897.0466666667|18898.434428031083|260706.25686407625|335087.83646925713|299.0|1.9679296686834136|  300.0| 3078.0|
// +------+-----------------+------------------+------------------+------------------+-----+------------------+-------+-------+
// 
val acr92total = srs.svytotal(y = col("acres92"))
// acr92total: DataFrame = [strata: int, yest: double ... 7 more fields]
acr92total.show
// +------+--------------+--------------------+-------------------+--------------------+-----+------------------+-------+-------+
// |strata|          yest|                 yse|                 lb|                  ub|   df|             tstat|smpSize|popSize|
// +------+--------------+--------------------+-------------------+--------------------+-----+------------------+-------+-------+
// |     1|9.1692710964E8|5.8169381169479676E7|8.024538586276267E8|1.0314003606523733E9|299.0|1.9679296686834136|  300.0| 3078.0|
// +------+--------------+--------------------+-------------------+--------------------+-----+------------------+-------+-------+
//
```

The methods also work for proportions.

```scala
val ltsrs = SRS(sdat, popSize = col("N"))
// ltsrs: SRS = SRS(
//   [acres92: int, lt200k: int ... 1 more field],
//   N,
//   null,
//   null,
//   0.05
// )
// ltsrs.show
val lt200mean = ltsrs.svymean(y = col("lt200k"))
// lt200mean: DataFrame = [strata: int, yest: double ... 7 more fields]
lt200mean.show
// +------+----+-------------------+-------------------+------------------+-----+------------------+-------+-------+
// |strata|yest|                yse|                 lb|                ub|   df|             tstat|smpSize|popSize|
// +------+----+-------------------+-------------------+------------------+-----+------------------+-------+-------+
// |     1|0.51|0.02746498377860801|0.45595084357216864|0.5640491564278314|299.0|1.9679296686834136|  300.0| 3078.0|
// +------+----+-------------------+-------------------+------------------+-----+------------------+-------+-------+
// 
val lt200total = ltsrs.svytotal(y = col("lt200k"))
// lt200total: DataFrame = [strata: int, yest: double ... 7 more fields]
lt200total.show
// +------+-------+-----------------+------------------+-----------------+-----+------------------+-------+-------+
// |strata|   yest|              yse|                lb|               ub|   df|             tstat|smpSize|popSize|
// +------+-------+-----------------+------------------+-----------------+-----+------------------+-------+-------+
// |     1|1569.78|84.53722007055545|1403.4166965151348|1736.143303484865|299.0|1.9679296686834136|  300.0| 3078.0|
// +------+-------+-----------------+------------------+-----------------+-----+------------------+-------+-------+
//
```

Note that you can specify the alpha value to calculate confidence intervals as
follows (the default alpha is 0.05).

```scala 
val t3 = ltsrs.svymean(0.1)
t3.show
```

