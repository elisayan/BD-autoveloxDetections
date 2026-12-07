package job1

import org.apache.spark.rdd.RDD
import org.apache.spark.sql.SparkSession
import org.apache.spark.SparkConf
import utils._

object Job1_Optimized {

  val path_to_datasets = "dataset/sample/"

  val path_rdd1 = path_to_datasets + "rdd1_Detections.csv"
  val path_rdd2 = path_to_datasets + "rdd2_InfoAutovelox.csv"
  val path_rdd3 = path_to_datasets + "rdd3_InfoOwners.csv"
  val path_rdd4 = path_to_datasets + "rdd4_SanctionsByRegion.csv"

  val path_output = "output/job1_optimized"

  // Tipo dell'RDD condiviso in cache per comodità e pulizia
  type CachedRecord = ((String, (Int, Int)), (String, (String, String, String), Int, String, String))

  def buildCachedRdd(spark: SparkSession, deploymentMode: String): RDD[CachedRecord] = {
    val sc = spark.sparkContext

    val rdd1_raw = sc.textFile(Commons.getDatasetPath(deploymentMode, path_rdd1))
    val rdd2_raw = sc.textFile(Commons.getDatasetPath(deploymentMode, path_rdd2))
    val rdd3_raw = sc.textFile(Commons.getDatasetPath(deploymentMode, path_rdd3))

    val rdd1 = rdd1_raw.zipWithIndex().filter(_._2 != 0).keys.flatMap(AutoveloxDetectionsParser.parseRdd1)
    val rdd2 = rdd2_raw.zipWithIndex().filter(_._2 != 0).keys.flatMap(AutoveloxDetectionsParser.parseRdd2)
    val rdd3 = rdd3_raw.zipWithIndex().filter(_._2 != 0).keys.flatMap(AutoveloxDetectionsParser.parseRdd3)

    val bRdd2 = sc.broadcast(
      rdd2.map(x => (x._1, (x._4, x._8))).collectAsMap()
    )

    rdd3
      .map(x => (x._8, (x._1, x._2, x._3, x._9, x._11)))
      .filter { case (_, (_, _, _, _, dateChangeProp)) => dateChangeProp == "Null" }
      .map { case (plate, (cf, name, surname, dateReg, _)) => (plate, (cf, name, surname, dateReg)) }
      .join(rdd1.map(x => (x._1, (x._2, x._3, x._4, x._5, x._6))))
      .filter { case (_, ((_, _, _, dateReg), (_, _, dateTimeDetection, _, _))) => dateTimeDetection > dateReg }
      .mapValues { case ((cf, name, surname, _), (idAutovelox, detectedSpeed, _, paidYN, violationYN)) =>
        val autoveloxInfo = bRdd2.value.getOrElse(idAutovelox, ("Unknown", 0))
        (autoveloxInfo, (cf, name, surname), (idAutovelox, detectedSpeed, paidYN, violationYN))
      }
      .map { case (plate, ((regione, maxSpeed), ownerInfo, (idAutovelox, detectedSpeed, paidYN, violationYN))) =>
        val fasciaSuperamento: (Int, Int) =
          if (violationYN == "Y") {
            val diff = detectedSpeed - maxSpeed
            val tierIdx = diff / 10
            if (tierIdx <= 3) (tierIdx * 10, (tierIdx + 1) * 10)
            else (40, 200)
          } else {
            (-1, -1)
          }

        ((regione, fasciaSuperamento), (plate, ownerInfo, idAutovelox, paidYN, violationYN))
      }
      .cache()
  }

  def runFromCache(spark: SparkSession, rddCached: RDD[CachedRecord], deploymentMode: String, writeMode: String): Unit = {
    val sc = spark.sparkContext
    val rdd4_raw = sc.textFile(Commons.getDatasetPath(deploymentMode, path_rdd4))
    val rdd4 = rdd4_raw.zipWithIndex().filter(_._2 != 0).keys.flatMap(AutoveloxDetectionsParser.parseRdd4)

    val bRdd4 = sc.broadcast(
      rdd4.map(x => ((x._1, x._2), (x._3, x._5))).collectAsMap()
    )

    rddCached
      .map { case (key @ (_, _), (plate, ownerInfo, idAutovelox, paidYN, violationYN)) =>
        val sanction = bRdd4.value.getOrElse(key, (0.0, 0))
        ((idAutovelox, plate), (sanction, ownerInfo, paidYN, violationYN))
      }
      .mapValues { case ((fineAmount, pointDeduction), ownerInfo, paidYN, violationYN) =>
        val isViolation = if (violationYN == "Y") 1 else 0
        val actualFine = if (paidYN == "N") fineAmount else 0.0
        val actualPoints = if (paidYN == "N") pointDeduction else 0
        (1, isViolation, actualFine, actualPoints, ownerInfo)
      }
      .reduceByKey((v1, v2) => (v1._1 + v2._1, v1._2 + v2._2, v1._3 + v2._3, v1._4 + v2._4, v1._5))
      .map { case ((_, plate), (numDetections, numViolations, totFine, totPoints, ownerInfo)) =>
        (plate, (1, numViolations.toDouble / numDetections, totFine, totPoints, ownerInfo))
      }
      .reduceByKey((v1, v2) => (v1._1 + v2._1, v1._2 + v2._2, v1._3 + v2._3, v1._4 + v2._4, v1._5))
      .map { case (_, (numAutovelox, sumViolationRates, totFine, totPoints, ownerInfo)) =>
        (ownerInfo, (1, sumViolationRates / numAutovelox, totFine, totPoints))
      }
      .reduceByKey((v1, v2) => (v1._1 + v2._1, v1._2 + v2._2, v1._3 + v2._3, v1._4 + v2._4))
      .map { case (ownerInfo, (numVehicles, sumVehicleRates, totFine, totPoints)) =>
        (ownerInfo, (sumVehicleRates / numVehicles, totFine, totPoints))
      }
      .saveAsTextFile(Commons.getDatasetPath(writeMode, path_output))
  }

  // Permette comunque di lanciare solo Job1_Optimized se necessario
  def main(args: Array[String]): Unit = {
    if (args.length < 1) return
    val spark = SparkSession.builder().config(new SparkConf().setAppName("Job1 Optimized")).getOrCreate()
    val deploymentMode = args(0)
    Commons.initializeSparkContext(deploymentMode, spark.sparkContext)
    val writeMode = if (deploymentMode == "sharedRemote") "remote" else deploymentMode

    val rddCached = buildCachedRdd(spark, deploymentMode)
    runFromCache(spark, rddCached, deploymentMode, writeMode)
  }
}