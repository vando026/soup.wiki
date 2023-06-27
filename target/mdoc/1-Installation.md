## Introduction and import

Welcome to the conviva-soup wiki. This wiki page provides installation instructions. 

1. You can either compile the JAR yourself by cloning this repo and running build.sbt. 
2. Download the latest JAR version from the versions folder of this repo (`soup_2_12_0_0_*.jar`) and upload it directly to your local JAR folder or to Databricks. 

Once this step is complete, you can import the soup objects like below:

```scala
import org.apache.spark.sql.{SparkSession, DataFrame, Column}
import org.apache.spark.sql.functions._
import conviva.soup.Design._
import conviva.soup.Compute._

val spark = SparkSession.builder
  .master("local[*]")
  .getOrCreate
// spark: SparkSession = org.apache.spark.sql.SparkSession@7ab0b0df
```

