Soup provides an `STRS` class from data obtained from a stratified random
sample. For this demonstration, I use the same data as before, where `region`
is the stratifying variable:

```scala
import org.apache.spark.sql.{SparkSession, DataFrame, Column}
import org.apache.spark.sql.functions._
import conviva.soup.Design._

val spark = SparkSession.builder
  .master("local[*]")
  .getOrCreate
// spark: SparkSession = org.apache.spark.sql.SparkSession@7fe2d4f4

// use test dataset for demo
val path = "./soup/src/test/data"
// path: String = "./soup/src/test/data"

val strdat = spark.read
  .option("inferSchema", "true")
  .option("header", "true")
  .csv(s"$path/agstrat.csv")
  .withColumn("lt200k",
    when(col("acres92") < 2e5, 1).otherwise(0))
  .withColumn("N", 
    when(col("region") === "NE", 220.0)
    .when(col("region") === "NC", 1054.0)
    .when(col("region") === "S", 1382.0)
    .when(col("region") === "W", 422.0))
// strdat: DataFrame = [county: string, state: string ... 5 more fields]
```

We pass the `region` column as an argument to the `strata` parameter. The estimated  means and totals by group are obtained using the `svymeans` and `svytotal` methods:

```scala
val dstr = STRS(strdat, popSize = col("N"), strata = col("region"))
// dstr: STRS = STRS(
//   [county: string, state: string ... 5 more fields],
//   N,
//   null,
//   region,
//   0.05
// )
val ac92mean = dstr.svymean(col("acres92"))
// ac92mean: DataFrame = [yest: double, yest: double ... 7 more fields]
ac92mean.show
// +------------------+------------------+------------------+---------------+-----------------+-----+----------------+-------+-------+
// |              yest|              yest|               yse|             lb|               ub|   df|           tstat|smpSize|popSize|
// +------------------+------------------+------------------+---------------+-----------------+-----+----------------+-------+-------+
// |295560.76523455395|295560.76523455395|16379.872726397462|263324.99999934|327796.5304697679|296.0|1.96801072716905|  300.0| 3078.0|
// +------------------+------------------+------------------+---------------+-----------------+-----+----------------+-------+-------+
// 
val ac92tot = dstr.svytotal(col("acres92"))
// ac92tot: DataFrame = [yest: double, yest: double ... 7 more fields]
ac92tot.show
// +-------------------+-------------------+-------------------+-------------------+--------------------+-----+----------------+-------+-------+
// |               yest|               yest|                yse|                 lb|                  ub|   df|           tstat|smpSize|popSize|
// +-------------------+-------------------+-------------------+-------------------+--------------------+-----+----------------+-------+-------+
// |9.097360353919572E8|9.097360353919572E8|5.041724825185139E7|8.105143499979686E8|1.0089577207859458E9|296.0|1.96801072716905|  300.0| 3078.0|
// +-------------------+-------------------+-------------------+-------------------+--------------------+-----+----------------+-------+-------+
//
```
