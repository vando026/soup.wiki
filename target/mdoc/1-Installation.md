## Introduction and import

This wiki page provides installation instructions. 

1. You can either compile the JAR yourself by cloning this repo and running build.sbt. 
2. Download the latest JAR version from the 
[target](https://github.com/Conviva-Internal/soup/tree/main/soup/target/scala-2.12) of this repo (`soup_2_12-0.0.*.jar`) and upload it directly to your local JAR folder or to Databricks. 

Once this step is complete, you can import the soup objects like below:

```scala
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import conviva.soup.Design._
import conviva.soup.Compute._

val spark = SparkSession.builder
  .master("local[*]")
  .getOrCreate
// spark: SparkSession = org.apache.spark.sql.SparkSession@104999b0
```

