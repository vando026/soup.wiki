This page documents how to estimate population quantities using data obtained from a simple
random sample (SRS).

### Demo: agricultural data

The data comes from 300 farms sampled from a population of 3078 farms in the
United States.  The columns `acres92` and  `acres87` represent the number of acres
for each farm in 1992 and 1987, respectively. I create a column (`lt200k`),
which assigns a farm the value 1 if a farm has less than 200,000 acres,
otherwise 0.

The code below imports the soup `Design` object and reads the data.
```scala 
import org.apache.spark.sql.{SparkSession, DataFrame, Column}
import org.apache.spark.sql.functions._
import conviva.soup.Design._

val spark = SparkSession.builder
  .master("local[*]")
  .getOrCreate
// spark: SparkSession = org.apache.spark.sql.SparkSession@12247836

// use test dataset for demo
val path = "./soup/src/test/data"
// path: String = "./soup/src/test/data"

// read in the data
val agdat = spark.read
  .option("inferSchema", "true")
  .option("header", "true")
  .csv(s"$path/agstrat.csv")
  .withColumn("lt200k", when(col("acres92") < 2e5, 1).otherwise(0).alias("lt200k"))
  .withColumn("N", lit(3078.0)) // the number of farms in population
// agdat: DataFrame = [county: string, state: string ... 6 more fields] // the number of farms in population
agdat.limit(5).show
// +----------------+-----+-------+------+-----------+-------+------+------+
// |          county|state|acres92|region|      strwt|acres87|lt200k|     N|
// +----------------+-----+-------+------+-----------+-------+------+------+
// |   PIERCE COUNTY|   NE| 297326|    NC|10.23300971| 179311|     0|3078.0|
// | JENNINGS COUNTY|   IN| 124694|    NC|10.23300971| 145104|     1|3078.0|
// |    WAYNE COUNTY|   OH| 246938|    NC|10.23300971|  59861|     0|3078.0|
// |VAN BUREN COUNTY|   MI| 206781|    NC|10.23300971| 220526|     0|3078.0|
// |  OZAUKEE COUNTY|   WI|  78772|    NC|10.23300971| 105586|     1|3078.0|
// +----------------+-----+-------+------+-----------+-------+------+------+
//
```

### SRS class

The `SRS` class is used to estimate population quantities from a SRS. It
requires a `DataFrame` and a `Column` representing the population size
(`popSize`) as arguments. An instance is created as follows:

```scala
val srs = SRS(agdat, popSize = col("N")))
```

There is also weight parameter; if omitted, a default sampling weight is computed
as w = N/n, where  n is the sample size (`smpSize`) and N is the population
size (`popSize`). For this dataset, the sampling weight = 3078/300. You can
override this weight with your own custom weight.

```scala
val srs = SRS(agdat, weights = lit(3078/300.0))
// srs: SRS = SRS(
//   [county: string, state: string ... 6 more fields],
//   null,
//   10.26,
//   null,
//   0.05
// )
```

You cannot specify both `popSize` and `weights`. A finite population correction
(FPC) factor is also calculated. For confidence intervals, the default alpha
value is 0.05, which you can change with the `alpha` parameter.

### Estimation

Given an `SRS` instance, you can estimate the mean or a proportion
using `svymean`:

```scala
val ac92mean = srs.svymean(y = col("acres92"))
// ac92mean: DataFrame = [ybar: double, yest: double ... 5 more fields]
ac92mean.show
// +---------+---------+------------------+-----------------+------------------+---+------------------+
// |     ybar|     yest|               yse|               lb|                ub| df|             tstat|
// +---------+---------+------------------+-----------------+------------------+---+------------------+
// |295612.67|295612.67|18359.325113078117|259482.8094129691|331742.53058703087|299|1.9679296686834136|
// +---------+---------+------------------+-----------------+------------------+---+------------------+
// 
val ac92prop = srs.svymean(y = col("lt200k"))
// ac92prop: DataFrame = [ybar: double, yest: double ... 5 more fields]
ac92prop.show
// +------------------+------------------+-------------------+-------------------+------------------+---+------------------+
// |              ybar|              yest|                yse|                 lb|                ub| df|             tstat|
// +------------------+------------------+-------------------+-------------------+------------------+---+------------------+
// |0.5133333333333333|0.5133333333333334|0.02746070940557169|0.45929258857101524|0.5673740780956517|299|1.9679296686834136|
// +------------------+------------------+-------------------+-------------------+------------------+---+------------------+
//
```

For totals, use `svytotal`:

```scala
val ac92tot = srs.svytotal(y = col("acres92"))
// ac92tot: DataFrame = [ybar: double, yest: double ... 5 more fields]
ac92tot.show
// +---------+-------------------+-------------------+-------------------+--------------------+---+------------------+
// |     ybar|               yest|                yse|                 lb|                  ub| df|             tstat|
// +---------+-------------------+-------------------+-------------------+--------------------+---+------------------+
// |295612.67|9.098957982600061E8|5.651000269805482E7|7.986880873731242E8|1.0211035091468879E9|299|1.9679296686834136|
// +---------+-------------------+-------------------+-------------------+--------------------+---+------------------+
//
```

To estimate the ratio, use the `svyratio` method:

```scala 
val acrat = srs.svyratio(num = col("acres92"), den = col("acres87"))
// acrat: DataFrame = [1: int, yest: double ... 5 more fields]
acrat.show
// +---+------------------+-------------------+------------------+------------------+---+------------------+
// |  1|              yest|                yse|                lb|                ub| df|             tstat|
// +---+------------------+-------------------+------------------+------------------+---+------------------+
// |  1|0.9789999167311697|0.08664330049199702|0.8084919951003166|1.1495078383620227|299|1.9679296686834136|
// +---+------------------+-------------------+------------------+------------------+---+------------------+
//
```

Another useful method is `summary`, which gives the aggregated data (mean, total, variance, etc) for a quantity
`y`. 

```scal mdoc
acrat.summary(y = col("acres92"))
```

### Estimation by strata

Estimates for  means (proportions), totals and ratios can be obtained by
strata. To do this, we must pass  arguments to the `strata` and `popSize`
parameters. Previously, the `popSize` was a single value,  `N = 3078`; in the
code below, `popSize` is now the number of farms in each population strata.

```scala 
// make a new popSize column
val regionCode: Column = typedLit(
    Map("NE" -> 220.0, "NC" -> 1054.0, "S" -> 1382.0, "W" -> 422.0))
// regionCode: Column = keys: [NE,NC,S,W], values: [220.0,1054.0,1382.0,422.0]
val agdat2 = agdat.withColumn("N", regionCode(col("region")))
// agdat2: DataFrame = [county: string, state: string ... 6 more fields]
```
Next, initiate a new instance of the `SRS` class with the `popSize` and `strata` parameters:

```scala
val tsrs = SRS(agdat2, popSize = col("N"), strata = col("region"))
// tsrs: SRS = SRS(
//   [county: string, state: string ... 6 more fields],
//   N,
//   null,
//   region,
//   0.05
// )
```

And call `svymean` or `svytotal`:

```scala
tsrs.svymean(col("acres92")).show
// +------+------------------+------------------+------------------+------------------+---+------------------+
// |region|              yest|               yse|                lb|                ub| df|             tstat|
// +------+------------------+------------------+------------------+------------------+---+------------------+
// |    NE| 97629.80952380953|18149.493862716245|59770.628739807195|135488.99030781185| 20|  2.08596344726587|
// |    NC| 300504.1553398058|16107.589410964953| 268554.8281188494|332453.48256076226|102|1.9834952584033176|
// |     W| 662295.5121951218| 93403.65459488073|473519.68452874117| 851071.3398615025| 40|2.0210753903062706|
// |     S|211315.04444444447| 18925.35436028575|  173883.991114391|248746.09777449793|134|1.9778257578416238|
// +------+------------------+------------------+------------------+------------------+---+------------------+
// 
tsrs.svytotal(col("acres92")).show
// +------+--------------------+--------------------+--------------------+--------------------+---+------------------+
// |region|                yest|                 yse|                  lb|                  ub| df|             tstat|
// +------+--------------------+--------------------+--------------------+--------------------+---+------------------+
// |    NE|2.1478558095238097E7|  3992888.6497975737|1.3149538322757585E7|2.9807577867718607E7| 20|  2.08596344726587|
// |    NC| 3.167313797281553E8|1.6977399239157062E7|2.8305678883726716E8|3.5040597061904347E8|102|1.9834952584033176|
// |     W|2.7948870614634144E8| 3.941634223903967E7| 1.998253068711288E8| 3.591521054215541E8| 40|2.0210753903062706|
// |     S|2.9203739142222226E8|2.6154839725914907E7| 2.403076757200884E8| 3.437671071243561E8|134|1.9778257578416238|
// +------+--------------------+--------------------+--------------------+--------------------+---+------------------+
//
```

As before, you can also specify `weights` instead of `popSize`:

```scala
val wts: Column = typedLit(
Map("NE" -> 2.0, "NC" -> 1.0, "S" -> 9.0, "W" -> 7.0))
// wts: Column = keys: [NE,NC,S,W], values: [2.0,1.0,9.0,7.0]
val wcol: Column = wts(col("region"))
// wcol: Column = keys: [NE,NC,S,W], values: [2.0,1.0,9.0,7.0][region]
val tsrs2 = SRS(agdat, weights = wcol, strata = col("region"))
// tsrs2: SRS = SRS(
//   [county: string, state: string ... 6 more fields],
//   null,
//   keys: [NE,NC,S,W], values: [2.0,1.0,9.0,7.0][region],
//   region,
//   0.05
// )
tsrs2.summary(y = col("acres92")).show
// +------+------------------+-----------+--------------------+-------+-------+------------------+------+
// |region|              ybar|       ysum|                yvar|smpSize|popSize|               fpc|weight|
// +------+------------------+-----------+--------------------+-------+-------+------------------+------+
// |    NE| 97629.80952380953|  2050226.0| 7.647472708161903E9|     21|   42.0|               0.5|   2.0|
// |    NC| 300504.1553398058|3.0951928E7|2.961818354328935...|    103|  103.0|               0.0|   1.0|
// |     W|  662295.512195122|2.7154116E7|3.961859502662561...|     41|  287.0|0.8571428571428572|   7.0|
// |     S|211315.04444444444|2.8527531E7|5.358748785619208E10|    135| 1215.0|0.8888888888888888|   9.0|
// +------+------------------+-----------+--------------------+-------+-------+------------------+------+
//
```
