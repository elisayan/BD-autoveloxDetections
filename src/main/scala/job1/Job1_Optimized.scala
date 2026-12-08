package job1

import org.apache.spark.rdd.RDD
import org.apache.spark.sql.SparkSession
import org.apache.spark.SparkConf
import utils._

object Job1_Optimized {

  val path_to_datasets = "dataset/big/"

  val path_rdd1 = path_to_datasets + "rdd1_Detections.csv"
  val path_rdd2 = path_to_datasets + "rdd2_InfoAutovelox.csv"
  val path_rdd3 = path_to_datasets + "rdd3_InfoOwners.csv"
  val path_rdd4 = path_to_datasets + "rdd4_SanctionsByRegion.csv"

  val path_output = "output/job1_optimized"

  // Type of the shared cached RDD for convenience and clarity
  type CachedRecord = ((String, (Int, Int)), (String, (String, String, String), Int, String, String))

  def buildCachedRdd(spark: SparkSession, deploymentMode: String): RDD[CachedRecord] = {
    // Definition of SparkContext for convenience
    val sc = spark.sparkContext

    // Loading raw files
    val rdd1_raw = sc.textFile(Commons.getDatasetPath(deploymentMode, path_rdd1))
    val rdd2_raw = sc.textFile(Commons.getDatasetPath(deploymentMode, path_rdd2))
    val rdd3_raw = sc.textFile(Commons.getDatasetPath(deploymentMode, path_rdd3))

    // Header removal & parsing
    val rdd1 = rdd1_raw.zipWithIndex().filter(_._2 != 0).keys.flatMap(AutoveloxDetectionsParser.parseRdd1)
    val rdd2 = rdd2_raw.zipWithIndex().filter(_._2 != 0).keys.flatMap(AutoveloxDetectionsParser.parseRdd2)
    val rdd3 = rdd3_raw.zipWithIndex().filter(_._2 != 0).keys.flatMap(AutoveloxDetectionsParser.parseRdd3)

    // Broadcast of lookup map (rdd2)
    val bRdd2 = sc.broadcast(
      rdd2.map(x => (x._1, (x._4, x._8))).collectAsMap()
    )

    // Main processing and caching
    rdd3
      // 1. (licensePlate, (cf, name, surname, dateReg, dateChangeProp))
      .map(x => (x._8, (x._1, x._2, x._3, x._9, x._11)))
      // 2. Filter current owners (dateChangeProp == "Null")
      .filter { case (_, (_, _, _, _, dateChangeProp)) => dateChangeProp.equalsIgnoreCase("null") }
      // 3. (licensePlate, (cf, name, surname, dateReg))
      .map { case (plate, (cf, name, surname, dateReg, _)) => (plate, (cf, name, surname, dateReg)) }
      // 4. Join with rdd1: (licensePlate, (idAutovelox, detectedSpeed, dateTimeDetection, paid_YN, violation_YN))
      .join(rdd1.map(x => (x._1, (x._2, x._3, x._4, x._5, x._6))))
      // 5. Remove detections prior to registration date
      .filter { case (_, ((_, _, _, dateReg), (_, _, dateTimeDetection, _, _))) => dateTimeDetection > dateReg }
      // 6. Lookup on bRdd2: (licensePlate, ((regione, maxSpeed), (cf, name, surname), (idAutovelox, detectedSpeed, paid_YN, violation_YN)))
      .mapValues { case ((cf, name, surname, _), (idAutovelox, detectedSpeed, _, paidYN, violationYN)) =>
        val autoveloxInfo = bRdd2.value.getOrElse(idAutovelox, ("Unknown", 0))
        (autoveloxInfo, (cf, name, surname), (idAutovelox, detectedSpeed, paidYN, violationYN))
      }
      // 7. Calculate exceedance tier -> ((regione, fasciaSuperamento), (licensePlate, (cf, name, surname), idAutovelox, paid_YN, violation_YN))
      .map { case (plate, ((regione, maxSpeed), ownerInfo, (idAutovelox, detectedSpeed, paidYN, violationYN))) =>
        val fasciaSuperamento: (Int, Int) =
          if (violationYN == "Y") {
            val diff = detectedSpeed - maxSpeed
            val tierIdx = diff / 10
            if (tierIdx <= 3) (tierIdx * 10, (tierIdx + 1) * 10)
            else (40, 200)
          } else {
            (-1, -1) // No sanction (consistent with type (Int, Int))
          }

        ((regione, fasciaSuperamento), (plate, ownerInfo, idAutovelox, paidYN, violationYN))
      }
      .cache()
  }

  def runFromCache(spark: SparkSession, rddCached: RDD[CachedRecord], deploymentMode: String, writeMode: String): Unit = {
    // Definition of SparkContext for convenience
    val sc = spark.sparkContext

    // Loading raw file
    val rdd4_raw = sc.textFile(Commons.getDatasetPath(deploymentMode, path_rdd4))

    // Header removal & parsing
    val rdd4 = rdd4_raw.zipWithIndex().filter(_._2 != 0).keys.flatMap(AutoveloxDetectionsParser.parseRdd4)

    // Broadcast of lookup map (rdd4)
    val bRdd4 = sc.broadcast(
      rdd4.map(x => ((x._1, x._2), (x._3, x._5))).collectAsMap()
    )

    // Final aggregations and saving
    rddCached
      // 8. ((idAutovelox, licensePlate), ((fineAmount, pointDeduction), (cf, name, surname), paid_YN, violation_YN))
      .map { case (key @ (_, _), (plate, ownerInfo, idAutovelox, paidYN, violationYN)) =>
        val sanction = bRdd4.value.getOrElse(key, (0.0, 0))
        ((idAutovelox, plate), (sanction, ownerInfo, paidYN, violationYN))
      }
      // 9. ((idAutovelox, licensePlate), (1, violationCount, fineAmount, pointDeduction, (cf, name, surname)))
      .mapValues { case ((fineAmount, pointDeduction), ownerInfo, paidYN, violationYN) =>
        val isViolation = if (violationYN == "Y") 1 else 0
        val actualFine = if (paidYN == "N") fineAmount else 0.0
        val actualPoints = if (paidYN == "N") pointDeduction else 0
        (1, isViolation, actualFine, actualPoints, ownerInfo)
      }
      // 10. Aggregation by (idAutovelox, licensePlate)
      .reduceByKey((v1, v2) => (v1._1 + v2._1, v1._2 + v2._2, v1._3 + v2._3, v1._4 + v2._4, v1._5))
      // 11. Mapping by licensePlate
      .map { case ((_, plate), (numDetections, numViolations, totFine, totPoints, ownerInfo)) =>
        (plate, (1, numViolations.toDouble / numDetections, totFine, totPoints, ownerInfo))
      }
      // 12. Aggregation by licensePlate
      .reduceByKey((v1, v2) => (v1._1 + v2._1, v1._2 + v2._2, v1._3 + v2._3, v1._4 + v2._4, v1._5))
      // 13. Mapping by owner (cf, name, surname)
      .map { case (_, (numAutovelox, sumViolationRates, totFine, totPoints, ownerInfo)) =>
        (ownerInfo, (1, sumViolationRates / numAutovelox, totFine, totPoints))
      }
      // 14. Aggregation by owner
      .reduceByKey((v1, v2) => (v1._1 + v2._1, v1._2 + v2._2, v1._3 + v2._3, v1._4 + v2._4))
      // 15. Final calculation: ((cf, name, surname), (violationRatePerOwner, totFineAmountPerOwner, totPointDeductionPerOwner))
      .map { case (ownerInfo, (numVehicles, sumVehicleRates, totFine, totPoints)) =>
        (ownerInfo, (sumVehicleRates / numVehicles, totFine, totPoints))
      }
      .saveAsTextFile(Commons.getDatasetPath(writeMode, path_output))
  }

  // Allows running Job1_Optimized standalone if needed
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