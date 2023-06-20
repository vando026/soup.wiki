## Introduction and import

This wiki page demos how to use the Soup package. First load the required
packages, including the `Design` and `Compute` objects from  Soup. 

```scala
import org.apache.spark.sql.{SparkSession, DataFrame, Column}
import org.apache.spark.sql.functions._
import conviva.soup.Design._
import conviva.soup.Compute._

val spark = SparkSession.builder
  .master("local[*]")
  .getOrCreate
// spark: SparkSession = org.apache.spark.sql.SparkSession@7f1a77
```

### Simple Random Sample: Estimation

This first demo shows how to estimate the mean and total for a simple random
sample (SRS) using agricultural data.  There is one column `acres92`, which is
the number of acres for 300  farms sampled in 1992 using a SRS design. I create
an additional column where rows with acres > 200,000 get 1 otherwise 0. The
total number of farms in the census is 3078.


```scala 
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
print(y1)
// Map(lb -> 260706.25686407625, yest -> 297897.0466666667, ub -> 335087.83646925713, yse -> 18898.434428031083, yvar -> 3.571508238305906E8)
val y2 = acsrs.svytotal()
// y2: Map[String, Double] = Map(
//   "lb" -> 8.024538586276268E8,
//   "yest" -> 9.169271096400001E8,
//   "ub" -> 1.0314003606523734E9,
//   "yse" -> 5.8169381169479676E7,
//   "yvar" -> 3.383676905640217E15
// )
print(y2)
// Map(lb -> 8.024538586276268E8, yest -> 9.169271096400001E8, ub -> 1.0314003606523734E9, yse -> 5.8169381169479676E7, yvar -> 3.383676905640217E15)
```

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
```

```scala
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
print(t1)
// Map(lb -> 0.45595084357216864, yest -> 0.51, ub -> 0.5640491564278314, yse -> 0.02746498377860801, yvar -> 7.54325333959201E-4)
val t2 = ltsrs.svytotal()
// t2: Map[String, Double] = Map(
//   "lb" -> 1403.4166965151348,
//   "yest" -> 1569.78,
//   "ub" -> 1736.143303484865,
//   "yse" -> 84.53722007055545,
//   "yvar" -> 7146.541577257523
// )
print(t2)
// Map(lb -> 1403.4166965151348, yest -> 1569.78, ub -> 1736.143303484865, yse -> 84.53722007055545, yvar -> 7146.541577257523)
```
