## Simple Random Sample: Estimation

This page demonstrates how to estimate population quantities for a simple
random sample (SRS). 

### Agricultural data
This first demo shows how to estimate the mean and total for a simple random
sample (SRS) using agricultural data.  There is one column `acres92`, which is
the number of acres for 300  farms sampled in 1992 using a SRS design. I create
an additional column where rows with acres > 200,000 get 1 otherwise 0. The
total number of farms in the census is 3078.



```scala 
import org.apache.spark.sql.{SparkSession, DataFrame, Column}
import org.apache.spark.sql.functions._
import conviva.soup.Design._
import conviva.soup.Compute._

val spark = SparkSession.builder
  .master("local[*]")
  .getOrCreate
// spark: SparkSession = org.apache.spark.sql.SparkSession@3955dd7b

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
  .withColumn("N_", lit(3078.0))
// sdat: DataFrame = [acres92: int, lt200k: int ... 1 more field]
sdat.show
// +-------+------+------+
// |acres92|lt200k|    N_|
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

The first class used is `Summarize`, which calculates the mean and variance of
the given column with the finite population correction (FPC) factor. 

```scala
val ac = Summarize(sdat, col("acres92")).data
// ac: DataFrame = [1: int, ybar: double ... 4 more fields]
ac.show
// +---+-----------------+--------------------+-----+------+------------------+
// |  1|             ybar|                yvar|    n|    N_|               fpc|
// +---+-----------------+--------------------+-----+------+------------------+
// |  1|297897.0466666667|1.187160081804058E11|300.0|3078.0|0.9025341130604289|
// +---+-----------------+--------------------+-----+------+------------------+
//
```

The `Simple` class, which is for a SRS design, is used to
compute either the estimated mean or total using the `svymean` and `svytotal` methods respectively. 

```scala
val acsrs = Simple(ac)
// acsrs: Simple = Simple([1: int, ybar: double ... 4 more fields])
val y1 = acsrs.svymean()
// y1: Map[String, Double] = Map(
//   "lb" -> 260706.25686407625,
//   "yest" -> 297897.0466666667,
//   "ub" -> 335087.83646925713,
//   "yse" -> 18898.434428031083,
//   "yvar" -> 3.571508238305906E8
// )
val y2 = acsrs.svytotal()
// y2: Map[String, Double] = Map(
//   "lb" -> 8.024538586276268E8,
//   "yest" -> 9.169271096400001E8,
//   "ub" -> 1.0314003606523734E9,
//   "yse" -> 5.8169381169479676E7,
//   "yvar" -> 3.383676905640217E15
// )
```

The output below shows that proportions can also be used for estimation. 

```scala
val lt = Summarize(sdat, col("lt200k")).data
// lt: DataFrame = [1: int, ybar: double ... 4 more fields]
lt.show
// +---+----+------------------+-----+------+------------------+
// |  1|ybar|              yvar|    n|    N_|               fpc|
// +---+----+------------------+-----+------+------------------+
// |  1|0.51|0.2507357859531772|300.0|3078.0|0.9025341130604289|
// +---+----+------------------+-----+------+------------------+
// 
val ltsrs = Simple(lt)
// ltsrs: Simple = Simple([1: int, ybar: double ... 4 more fields])
val t1 = ltsrs.svymean()
// t1: Map[String, Double] = Map(
//   "lb" -> 0.45595084357216864,
//   "yest" -> 0.51,
//   "ub" -> 0.5640491564278314,
//   "yse" -> 0.02746498377860801,
//   "yvar" -> 7.54325333959201E-4
// )
val t2 = ltsrs.svytotal()
// t2: Map[String, Double] = Map(
//   "lb" -> 1403.4166965151348,
//   "yest" -> 1569.78,
//   "ub" -> 1736.143303484865,
//   "yse" -> 84.53722007055545,
//   "yvar" -> 7146.541577257523
// )
```

### Conviva data

The next demonstration uses Conviva 1 minute data for June 2023, 19:20.
Consider this to be the census data. 

```scala
val pdat = spark.read.parquet(s"$path/tlb_ssm101_23_06_19_20.parquet")
// pdat: DataFrame = [customerId: bigint, sessionId: bigint ... 14 more fields]
pdat.columns
// res3: Array[String] = Array(
//   "customerId",
//   "sessionId",
//   "firstReceivedTimeMs",
//   "latestReceivedTimeMs",
//   "isEnded",
//   "life_bufferingEvents",
//   "life_bufferingTimeMs",
//   "life_endedStatus",
//   "life_exitDuringPreRoll",
//   "life_heartbeatCount",
//   "life_isExitDueToCIR",
//   "life_joinTimeMs",
//   "life_hasJoined",
//   "life_rebufferingRatioPct",
//   "life_contentWatchedTimeMs",
//   "cluId"
// )
```

First calculate the population quantities from the census data. 

```scala 
// Calculate population quantities
val N = pdat.count.toDouble
// N: Double = 58872.0

val popVars = pdat.agg(
    sum(col("isEnded").cast("integer")).alias("isEnded"),
    sum(col("life_hasJoined").cast("integer")).alias("hasJoined"),
    sum(col("life_isExitDueToCIR").cast("integer")).alias("isExitDueToCIR"),
    sum(col("life_exitDuringPreRoll").cast("integer")).alias("exitDuringPreRoll"),
    sum(col("life_heartbeatCount")).alias("heartbeatCount")
)
// popVars: DataFrame = [isEnded: bigint, hasJoined: bigint ... 3 more fields]
popVars.show
// +-------+---------+--------------+-----------------+--------------+
// |isEnded|hasJoined|isExitDueToCIR|exitDuringPreRoll|heartbeatCount|
// +-------+---------+--------------+-----------------+--------------+
// |   2437|    58489|            42|                0|       2548301|
// +-------+---------+--------------+-----------------+--------------+
//
``` 

Now, simulate sampling by dropping `custId = 2` and using the remaining two clusters to estimate the
metric quantities. Sessions were randomly assigned to clusterId using a uniform
distribution. 

```scala 
// drop cluster 2
val smpdat = pdat.where(col("cluId") =!= 2)
// smpdat: org.apache.spark.sql.Dataset[org.apache.spark.sql.Row] = [customerId: bigint, sessionId: bigint ... 14 more fields]
// add column with popSize N (required)
val smpdat1 = smpdat.withColumn("N_", lit(N))
// smpdat1: DataFrame = [customerId: bigint, sessionId: bigint ... 15 more fields]
``` 
We are ready to use the `Summarize` and `Simple` classes for estimation. The
below code estimates the  number of `isEnded` and `hasJoined` sessions. 

```scala
val ended = Summarize(smpdat1, col("isEnded").cast("integer")).data
// ended: DataFrame = [1: int, ybar: double ... 4 more fields]
ended.show
// +---+-------------------+--------------------+-------+-------+------------------+
// |  1|               ybar|                yvar|      n|     N_|               fpc|
// +---+-------------------+--------------------+-------+-------+------------------+
// |  1|0.04052845424577722|0.038886892353219876|39133.0|58872.0|0.3352867237396385|
// +---+-------------------+--------------------+-------+-------+------------------+
// 

val smpEnded = Simple(ended)
// smpEnded: Simple = Simple([1: int, ybar: double ... 4 more fields])
smpEnded.svytotal()
// res6: Map[String, Double] = Map(
//   "lb" -> 2319.3858965181244,
//   "yest" -> 2385.9911583573967,
//   "ub" -> 2452.596420196669,
//   "yse" -> 33.98184979983521,
//   "yvar" -> 1154.7661158185601
// )
```

```scala
val joined = Summarize(smpdat1, col("life_hasJoined").cast("integer")).data
// joined: DataFrame = [1: int, ybar: double ... 4 more fields]
joined.show
// +---+------------------+--------------------+-------+-------+------------------+
// |  1|              ybar|                yvar|      n|     N_|               fpc|
// +---+------------------+--------------------+-------+-------+------------------+
// |  1|0.9937137454322439|0.006246897203729242|39133.0|58872.0|0.3352867237396385|
// +---+------------------+--------------------+-------+-------+------------------+
// 
val smpJoined = Simple(joined)
// smpJoined: Simple = Simple([1: int, ybar: double ... 4 more fields])
smpJoined.svytotal()
// res8: Map[String, Double] = Map(
//   "lb" -> 58475.22005708421,
//   "yest" -> 58501.915621087064,
//   "ub" -> 58528.61118508992,
//   "yse" -> 13.620014713793015,
//   "yvar" -> 185.50480080393822
// )
```
