This page demonstrates how to estimate population quantities for a simple
random sample (SRS) using the `SRS` class from `soup`. 

### Demo: agricultural data

For demonstration, I use a data collected from a SRS of 300 from 3078 farms in the United
States from a total of 3078 farms.  The first columns (`acres92`) is the number
of acres each farm has for 1992, the second columns (`acres87`) is for 1987. I
create a third column (`lt200k`), which assigns a farm the value 1 if it has  
less than 200,000 acres, otherwise 0.

```scala 
import org.apache.spark.sql.{SparkSession, DataFrame, Column}
import org.apache.spark.sql.functions._
import conviva.soup.Design._

val spark = SparkSession.builder
  .master("local[*]")
  .getOrCreate
// spark: SparkSession = org.apache.spark.sql.SparkSession@534f5fd3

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

### Estimation

This section shows how to estimate means (proportions), totals, and ratios
using the `SRS` class.  The `SRS` class takes a `DataFrame` and a `Column`
representing the population size (`popSize`) as arguments. 

```scala
val srs = SRS(agdat, popSize = col("N"), weights = lit(3078/300))
// srs: SRS = SRS(
//   [acres92: int, acres87: int ... 2 more fields],
//   N,
//   10,
//   null,
//   0.05
// )
```

The sampling weights (w = N/n) are computed using the sample size of the data (n = `smpSize`) and the population size (N = `popSize`). You can override this computation by providing your own weight as an argument, which must be a constant `lit(weight)`. A finite population correction (FPC) factor will also be calculated. For confidence intervals, shown later, the default alpha value is 0.05, which you can change with the `alpha` parameter.


Given an `SRS` instance, you can estimate the mean of a quantity using `svymean`:

```scala
val ac92mean = srs.svymean(y = col("acres92"))
// ac92mean: DataFrame = [strata: int, yest: double ... 7 more fields]
ac92mean.show
// +------+------------------+------------------+-----------------+-----------------+-----+------------------+-------+-------+
// |strata|              yest|               yse|               lb|               ub|   df|             tstat|smpSize|popSize|
// +------+------------------+------------------+-----------------+-----------------+-----+------------------+-------+-------+
// |     1|290347.99870045483|18898.434428031083|253157.2088978644|327538.7885030453|299.0|1.9679296686834136|  300.0| 3078.0|
// +------+------------------+------------------+-----------------+-----------------+-----+------------------+-------+-------+
//
```
or the total using `svytotal`:
```scala
val ac92tot = srs.svytotal(y = col("acres92"))
// ac92tot: DataFrame = [strata: int, yest: double ... 7 more fields]
ac92tot.show
// +------+-----------+--------------------+-------------------+--------------------+-----+------------------+-------+-------+
// |strata|       yest|                 yse|                 lb|                  ub|   df|             tstat|smpSize|popSize|
// +------+-----------+--------------------+-------------------+--------------------+-----+------------------+-------+-------+
// |     1|8.9369114E8|5.8169381169479676E7|7.792178889876267E8|1.0081643910123733E9|299.0|1.9679296686834136|  300.0| 3078.0|
// +------+-----------+--------------------+-------------------+--------------------+-----+------------------+-------+-------+
//
```

The `svymean` method also works for proportions:

```scala
val ac92prop = srs.svymean(y = col("lt200k"))
// ac92prop: DataFrame = [strata: int, yest: double ... 7 more fields]
ac92prop.show
// +------+-------------------+-------------------+-------------------+------------------+-----+------------------+-------+-------+
// |strata|               yest|                yse|                 lb|                ub|   df|             tstat|smpSize|popSize|
// +------+-------------------+-------------------+-------------------+------------------+-----+------------------+-------+-------+
// |     1|0.49707602339181284|0.02746498377860801|0.44302686696398147|0.5511251798196443|299.0|1.9679296686834136|  300.0| 3078.0|
// +------+-------------------+-------------------+-------------------+------------------+-----+------------------+-------+-------+
//
```

To estimate the ratio, use the `svyratio` method. 

```scala 
val acrat = srs.svyratio(num = col("acres92"), den = col("acres87"))
// acrat: DataFrame = [strata: int, yest: double ... 7 more fields]
acrat.show
// +------+------------------+--------------------+------------------+------------------+-----+------------------+-------+-------+
// |strata|              yest|                 yse|                lb|                ub|   df|             tstat|smpSize|popSize|
// +------+------------------+--------------------+------------------+------------------+-----+------------------+-------+-------+
// |     1|0.9865652371433473|0.005750472694966...|0.9752487113179693|0.9978817629687253|299.0|1.9679296686834136|  300.0| 3078.0|
// +------+------------------+--------------------+------------------+------------------+-----+------------------+-------+-------+
//
```

### Estimation by strata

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
tsrs.svymean(col("acres92")).show
// +------+------------------+------------------+------------------+------------------+-----+------------------+-------+-------+
// |strata|              yest|               yse|                lb|                ub|   df|             tstat|smpSize|popSize|
// +------+------------------+------------------+------------------+------------------+-----+------------------+-------+-------+
// |    NE| 97629.80952380953|18149.493862716245|59770.628739807195|135488.99030781185| 20.0|  2.08596344726587|   21.0|  220.0|
// |    NC| 300504.1553398058|16107.589410964953| 268554.8281188494|332453.48256076226|102.0|1.9834952584033176|  103.0| 1054.0|
// |     W| 662295.5121951218| 93403.65459488073|473519.68452874117| 851071.3398615025| 40.0|2.0210753903062706|   41.0|  422.0|
// |     S|211315.04444444447| 18925.35436028575|  173883.991114391|248746.09777449793|134.0|1.9778257578416238|  135.0| 1382.0|
// +------+------------------+------------------+------------------+------------------+-----+------------------+-------+-------+
// 
tsrs.svytotal(col("acres92")).show
// +------+--------------------+--------------------+--------------------+--------------------+-----+------------------+-------+-------+
// |strata|                yest|                 yse|                  lb|                  ub|   df|             tstat|smpSize|popSize|
// +------+--------------------+--------------------+--------------------+--------------------+-----+------------------+-------+-------+
// |    NE|2.1478558095238097E7|  3992888.6497975737|1.3149538322757585E7|2.9807577867718607E7| 20.0|  2.08596344726587|   21.0|  220.0|
// |    NC| 3.167313797281553E8|1.6977399239157062E7|2.8305678883726716E8|3.5040597061904347E8|102.0|1.9834952584033176|  103.0| 1054.0|
// |     W|2.7948870614634144E8| 3.941634223903967E7| 1.998253068711288E8| 3.591521054215541E8| 40.0|2.0210753903062706|   41.0|  422.0|
// |     S|2.9203739142222226E8|2.6154839725914907E7| 2.403076757200884E8| 3.437671071243561E8|134.0|1.9778257578416238|  135.0| 1382.0|
// +------+--------------------+--------------------+--------------------+--------------------+-----+------------------+-------+-------+
//
```

