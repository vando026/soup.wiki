### Conviva data

The second demo uses Conviva 1-minute data for June 2023, 19:20.
Consider this to be the census data. 

```scala
import org.apache.spark.sql.{SparkSession}
import org.apache.spark.sql.functions._
import conviva.soup.Design._

val spark = SparkSession.builder
  .master("local[*]")
  .getOrCreate
// spark: SparkSession = org.apache.spark.sql.SparkSession@4ae69cdc

// use test dataset for demo
val path = "./soup/src/test/data"
// path: String = "./soup/src/test/data"

val pdat = spark.read.parquet(s"$path/tlb_ssm101_23_06_19_20.parquet")
// pdat: org.apache.spark.sql.package.DataFrame = [customerId: bigint, sessionId: bigint ... 14 more fields]
pdat.columns
// res0: Array[String] = Array(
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
// popVars: org.apache.spark.sql.package.DataFrame = [isEnded: bigint, hasJoined: bigint ... 3 more fields]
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
// smpdat1: org.apache.spark.sql.package.DataFrame = [customerId: bigint, sessionId: bigint ... 16 more fields]
``` 

We can use  the `SRS` class for estimation. The
below code estimates the  number of `isEnded` and `hasJoined` sessions from the
sample data. 

```scala
val srs = SRS(smpdat1, popSize = col("N"))
// srs: SRS = SRS(
//   [customerId: bigint, sessionId: bigint ... 16 more fields],
//   N,
//   null,
//   null,
//   0.05
// )
srs.svytotal(col("isEnded")).show
// +------+-----------------+-----------------+-----------------+------------------+-------+-----------------+-------+-------+
// |strata|             yest|              yse|               lb|                ub|     df|            tstat|smpSize|popSize|
// +------+-----------------+-----------------+-----------------+------------------+-------+-----------------+-------+-------+
// |     1|2385.991158357396|33.98184979983521|2319.385896518124|2452.5964201966685|39132.0|1.960024608183494|39133.0|58872.0|
// +------+-----------------+-----------------+-----------------+------------------+-------+-----------------+-------+-------+
// 
srs.svytotal(col("hasJoined")).show
// +------+-----------------+------------------+----------------+-----------------+-------+-----------------+-------+-------+
// |strata|             yest|               yse|              lb|               ub|     df|            tstat|smpSize|popSize|
// +------+-----------------+------------------+----------------+-----------------+-------+-----------------+-------+-------+
// |     1|58501.91562108706|13.620014713793015|58475.2200570842|58528.61118508991|39132.0|1.960024608183494|39133.0|58872.0|
// +------+-----------------+------------------+----------------+-----------------+-------+-----------------+-------+-------+
//
```


