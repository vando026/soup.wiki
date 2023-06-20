## Introduction and import

### Simple Random Sample: Estimation

```scala
import org.apache.spark.sql.{SparkSession, DataFrame, Column}
import org.apache.spark.sql.functions._
import conviva.soup.Design.Simple  
import conviva.soup.Compute._

val spark = SparkSession.builder
  .master("local[*]")
  .getOrCreate
// spark: SparkSession = org.apache.spark.sql.SparkSession@57863b6d
```


```scala 
// use test dataset for demo
val path = "./soup/src/test/data"
// path: String = "./soup/src/test/data"

// read in the data
val srs_ = spark.read
  .option("inferSchema", "true")
  .option("header", "true")
  .csv(s"$path/agsrs.csv")
  .select(
    col("acres92"),
    when(col("acres92") < 2e5, 1).otherwise(0).alias("lt200k")
  )
  .withColumn("N_", lit(3078.0))
// srs_: DataFrame = [acres92: int, lt200k: int ... 1 more field]
```
