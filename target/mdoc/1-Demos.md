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
// spark: SparkSession = org.apache.spark.sql.SparkSession@4e0a670d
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

The first class used is `Summarize`,  The `Simple` class is used to
computation and comes with `svymean` and `svytotal` methods to do estimation. 

```scala 
val ac = Summarize(sdat, col("acres92")).data
val acsrs = Simple(ac)
val y1 = acsrs.svymean()
y1.show
val y2 = acsrs.svytotal()
y2.show
```

```scala 
val lt = Summarize(sdat, col("lt200k")).data
val ltsrs = Simple(lt)
val t1 = ltsrs.svymean()
t1.show
val t2 = dsrs.svytotal()
t2.show
```
