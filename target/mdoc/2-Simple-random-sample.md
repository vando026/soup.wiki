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
import conviva.soup.Compute._

val spark = SparkSession.builder
  .master("local[*]")
  .getOrCreate
// spark: SparkSession = org.apache.spark.sql.SparkSession@2dafc95e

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

I use the `Summarize` class to aggregate the data and obtain the mean and
variance of `acres92`  with the finite population correction (FPC) factor. You
can specify any column name, but you must make sure you pass a column called
`N`, which represents the population total.

```scala
val ac = Summarize(sdat, y = "acres92").compute
// ac: DataFrame = [1: int, ybar: double ... 4 more fields]
ac.show
// +---+-----------------+--------------------+-----+------+------------------+
// |  1|             ybar|                yvar| smpN|     N|               fpc|
// +---+-----------------+--------------------+-----+------+------------------+
// |  1|297897.0466666667|1.187160081804058E11|300.0|3078.0|0.9025341130604289|
// +---+-----------------+--------------------+-----+------+------------------+
//
```

The `Simple` class is used to obtain estimates from a SRS design. To
compute either the estimated mean or total, use the `svymean` and `svytotal` methods respectively. 

```scala
val acsrs = Simple(ac)
// acsrs: Simple = Simple([1: int, ybar: double ... 4 more fields])
val y1 = acsrs.svymean()
// y1: DataFrame = [1: int, yest: double ... 7 more fields]
y1.show
// +---+-----------------+------------------+------------------+------------------+-----+------------------+-----+------+
// |  1|             yest|               yse|                lb|                ub|   df|             tstat| smpN|     N|
// +---+-----------------+------------------+------------------+------------------+-----+------------------+-----+------+
// |  1|297897.0466666667|18898.434428031083|260706.25686407625|335087.83646925713|299.0|1.9679296686834136|300.0|3078.0|
// +---+-----------------+------------------+------------------+------------------+-----+------------------+-----+------+
// 
val y2 = acsrs.svytotal()
// y2: DataFrame = [1: int, yest: double ... 7 more fields]
y2.show
// +---+-------------------+--------------------+-------------------+--------------------+-----+------------------+-----+------+
// |  1|               yest|                 yse|                 lb|                  ub|   df|             tstat| smpN|     N|
// +---+-------------------+--------------------+-------------------+--------------------+-----+------------------+-----+------+
// |  1|9.169271096400001E8|5.8169381169479676E7|8.024538586276268E8|1.0314003606523734E9|299.0|1.9679296686834136|300.0|3078.0|
// +---+-------------------+--------------------+-------------------+--------------------+-----+------------------+-----+------+
//
```

The methods also work for proportions.

```scala
val lt = Summarize(sdat, y = "lt200k").compute
// lt: DataFrame = [1: int, ybar: double ... 4 more fields]
lt.show
// +---+----+------------------+-----+------+------------------+
// |  1|ybar|              yvar| smpN|     N|               fpc|
// +---+----+------------------+-----+------+------------------+
// |  1|0.51|0.2507357859531772|300.0|3078.0|0.9025341130604289|
// +---+----+------------------+-----+------+------------------+
// 
val ltsrs = Simple(lt)
// ltsrs: Simple = Simple([1: int, ybar: double ... 4 more fields])
val t1 = ltsrs.svymean()
// t1: DataFrame = [1: int, yest: double ... 7 more fields]
t1.show
// +---+----+-------------------+-------------------+------------------+-----+------------------+-----+------+
// |  1|yest|                yse|                 lb|                ub|   df|             tstat| smpN|     N|
// +---+----+-------------------+-------------------+------------------+-----+------------------+-----+------+
// |  1|0.51|0.02746498377860801|0.45595084357216864|0.5640491564278314|299.0|1.9679296686834136|300.0|3078.0|
// +---+----+-------------------+-------------------+------------------+-----+------------------+-----+------+
// 
val t2 = ltsrs.svytotal()
// t2: DataFrame = [1: int, yest: double ... 7 more fields]
t2.show
// +---+-------+-----------------+------------------+-----------------+-----+------------------+-----+------+
// |  1|   yest|              yse|                lb|               ub|   df|             tstat| smpN|     N|
// +---+-------+-----------------+------------------+-----------------+-----+------------------+-----+------+
// |  1|1569.78|84.53722007055545|1403.4166965151348|1736.143303484865|299.0|1.9679296686834136|300.0|3078.0|
// +---+-------+-----------------+------------------+-----------------+-----+------------------+-----+------+
//
```

Note that you can specify the alpha value to calculate confidence intervals as
follows (the default alpha is 0.05).

```scala
val t3 = ltsrs.svymean(0.1)
// t3: DataFrame = [1: int, yest: double ... 7 more fields]
t3.show
// +---+----+-------------------+-------------------+------------------+-----+------------------+-----+------+
// |  1|yest|                yse|                 lb|                ub|   df|             tstat| smpN|     N|
// +---+----+-------------------+-------------------+------------------+-----+------------------+-----+------+
// |  1|0.51|0.02746498377860801|0.46468371696236066|0.5553162830376394|299.0|1.6499657674269366|300.0|3078.0|
// +---+----+-------------------+-------------------+------------------+-----+------------------+-----+------+
//
```

You can also obtain estimates by some grouping variable. Consider the obtaining
estimates for `acres92` by region (the grouping variable).  


```scala
val strdat_ = spark.read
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
// strdat_: DataFrame = [county: string, state: string ... 5 more fields]
```

We pass the `region` column as an argument to the `strata` parameter. The estimated  means and totals by group are obtained using the `svymeans` and `svytotal` methods, as before. 

```scala
val strdat = Summarize(strdat_, y = "acres92", strata = "region").compute
// strdat: DataFrame = [region: string, ybar: double ... 4 more fields]
val dstr = Simple(strdat)
// dstr: Simple = Simple([region: string, ybar: double ... 4 more fields])
val regionMeans  = dstr.svymean()
// regionMeans: DataFrame = [region: string, yest: double ... 7 more fields]
regionMeans.show
// +------+------------------+------------------+------------------+------------------+-----+------------------+-----+------+
// |region|              yest|               yse|                lb|                ub|   df|             tstat| smpN|     N|
// +------+------------------+------------------+------------------+------------------+-----+------------------+-----+------+
// |    NE| 97629.80952380953|18149.493862716245|59770.628739807195|135488.99030781185| 20.0|  2.08596344726587| 21.0| 220.0|
// |    NC| 300504.1553398058|16107.589410964953| 268554.8281188494|332453.48256076226|102.0|1.9834952584033176|103.0|1054.0|
// |     W|  662295.512195122| 93403.65459488073| 473519.6845287413| 851071.3398615026| 40.0|2.0210753903062706| 41.0| 422.0|
// |     S|211315.04444444444| 18925.35436028575|  173883.991114391|248746.09777449787|134.0|1.9778257578416238|135.0|1382.0|
// +------+------------------+------------------+------------------+------------------+-----+------------------+-----+------+
// 
val regionTots = dstr.svytotal()
// regionTots: DataFrame = [region: string, yest: double ... 7 more fields]
regionTots.show
// +------+--------------------+--------------------+--------------------+--------------------+-----+------------------+-----+------+
// |region|                yest|                 yse|                  lb|                  ub|   df|             tstat| smpN|     N|
// +------+--------------------+--------------------+--------------------+--------------------+-----+------------------+-----+------+
// |    NE|2.1478558095238097E7|  3992888.6497975737|1.3149538322757585E7|2.9807577867718607E7| 20.0|  2.08596344726587| 21.0| 220.0|
// |    NC| 3.167313797281553E8|1.6977399239157062E7|2.8305678883726716E8|3.5040597061904347E8|102.0|1.9834952584033176|103.0|1054.0|
// |     W|2.7948870614634144E8| 3.941634223903967E7| 1.998253068711288E8| 3.591521054215541E8| 40.0|2.0210753903062706| 41.0| 422.0|
// |     S| 2.920373914222222E8|2.6154839725914907E7|2.4030767572008833E8|3.4376710712435603E8|134.0|1.9778257578416238|135.0|1382.0|
// +------+--------------------+--------------------+--------------------+--------------------+-----+------------------+-----+------+
//
```

### Conviva data

The second demo uses Conviva 1 minute data for June 2023, 19:20.
Consider this to be the census data. 

```scala
val pdat = spark.read.parquet(s"$path/tlb_ssm101_23_06_19_20.parquet")
// pdat: DataFrame = [customerId: bigint, sessionId: bigint ... 14 more fields]
pdat.columns
// res10: Array[String] = Array(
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

Now, we need to impose some sampling strategy on this data. Sessions were randomly assigned to clusterId using a uniform distribution. Therefore, we can simulate a SRS design by dropping `custId = 2` and using the remaining two clusters to estimate the population quantities. 

```scala 
// drop cluster 2
val smpdat = pdat.where(col("cluId") =!= 2)
// smpdat: org.apache.spark.sql.Dataset[org.apache.spark.sql.Row] = [customerId: bigint, sessionId: bigint ... 14 more fields]
// add column with popSize N (required)
val smpdat1 = smpdat
    .withColumn("N", lit(N))
    .withColumn("isEnded", col("isEnded").cast("integer"))
    .withColumn("hasJoined", col("life_hasJoined").cast("integer"))
// smpdat1: DataFrame = [customerId: bigint, sessionId: bigint ... 16 more fields]
``` 

We are ready to use the `Summarize` and `Simple` classes for estimation. The
below code estimates the  number of `isEnded` and `hasJoined` sessions from the
sample data. 

```scala
val ended = Summarize(smpdat1, y = "isEnded").compute
// ended: DataFrame = [1: int, ybar: double ... 4 more fields]
ended.show
// +---+-------------------+--------------------+-------+-------+------------------+
// |  1|               ybar|                yvar|   smpN|      N|               fpc|
// +---+-------------------+--------------------+-------+-------+------------------+
// |  1|0.04052845424577722|0.038886892353219876|39133.0|58872.0|0.3352867237396385|
// +---+-------------------+--------------------+-------+-------+------------------+
// 

val smpEnded = Simple(ended)
// smpEnded: Simple = Simple([1: int, ybar: double ... 4 more fields])
smpEnded.svytotal()
// res13: DataFrame = [1: int, yest: double ... 7 more fields]
```

```scala
val joined = Summarize(smpdat1, y = "hasJoined").compute
// joined: DataFrame = [1: int, ybar: double ... 4 more fields]
joined.show
// +---+------------------+--------------------+-------+-------+------------------+
// |  1|              ybar|                yvar|   smpN|      N|               fpc|
// +---+------------------+--------------------+-------+-------+------------------+
// |  1|0.9937137454322439|0.006246897203729242|39133.0|58872.0|0.3352867237396385|
// +---+------------------+--------------------+-------+-------+------------------+
// 
val smpJoined = Simple(joined)
// smpJoined: Simple = Simple([1: int, ybar: double ... 4 more fields])
smpJoined.svytotal()
// res15: DataFrame = [1: int, yest: double ... 7 more fields]
```
