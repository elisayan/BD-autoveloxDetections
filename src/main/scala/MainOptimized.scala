import job1.Job1_Optimized
import job2.Job2_Optimized
import org.apache.spark.SparkConf
import org.apache.spark.sql.SparkSession
import utils.Commons

object MainOptimized {
  def main(args: Array[String]): Unit = {
    if (args.length < 1) {
      println("The first parameter should indicate the deployment mode (\"local\", \"remote\", or \"sharedRemote\")")
      return
    }

    val spark = SparkSession.builder()
      .config(new SparkConf().setAppName("Job1 and Job2 Optimized"))
      .getOrCreate()

    val deploymentMode = args(0)
    Commons.initializeSparkContext(deploymentMode, spark.sparkContext)
    val writeMode = if (deploymentMode == "sharedRemote") "remote" else deploymentMode

    // 1. Calcola e mette in cache l'RDD condiviso
    val rddCached = Job1_Optimized.buildCachedRdd(spark, deploymentMode)

    // 2. Esegue Job 1 e salva in output/job1_optimized
    Job1_Optimized.runFromCache(spark, rddCached, deploymentMode, writeMode)

    // 3. Riutilizza rddCached già in RAM per Job 2 e salva in output/job2_optimized
    Job2_Optimized.runFromCache(rddCached, writeMode)
  }
}