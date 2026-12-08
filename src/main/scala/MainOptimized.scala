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

    // Compute and cache the shared RDD
    val rddCached = Job1_Optimized.buildCachedRdd(spark, deploymentMode)

    // Run Job 1 and save to output/job1_optimized
    Job1_Optimized.runFromCache(spark, rddCached, deploymentMode, writeMode)

    // Reuse rddCached already in RAM for Job 2 and save to output/job2_optimized
    Job2_Optimized.runFromCache(rddCached, writeMode)
  }
}