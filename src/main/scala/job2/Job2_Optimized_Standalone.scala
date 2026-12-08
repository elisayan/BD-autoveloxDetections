package job2

import org.apache.spark.SparkConf
import org.apache.spark.sql.SparkSession
import utils._

object Job2_Optimized_Standalone {

  val path_to_datasets = "dataset/big/"

  val path_rdd1 = path_to_datasets + "rdd1_Detections.csv"
  val path_rdd2 = path_to_datasets + "rdd2_InfoAutovelox.csv"
  val path_rdd3 = path_to_datasets + "rdd3_InfoOwners.csv"
  val path_rdd4 = path_to_datasets + "rdd4_SanctionsByRegion.csv"

  val path_output_job2 = "output/job2_optimized_standalone"

  def main(args: Array[String]): Unit = {
    val sparkConf = new SparkConf()
      .setAppName("Job2 Optimized Standalone")
    val spark = SparkSession.builder().config(sparkConf).getOrCreate()

    if (args.length < 1) {
      println("The first parameter should indicate the deployment mode (\"local\", \"remote\", or \"sharedRemote\")")
      return
    }

    val deploymentMode = args(0)
    Commons.initializeSparkContext(deploymentMode, spark.sparkContext)
    val writeMode = if (deploymentMode == "sharedRemote") "remote" else deploymentMode

    val sc = spark.sparkContext

    // Loading raw files
    val rdd1_raw = sc.textFile(Commons.getDatasetPath(deploymentMode, path_rdd1))
    val rdd2_raw = sc.textFile(Commons.getDatasetPath(deploymentMode, path_rdd2))
    val rdd3_raw = sc.textFile(Commons.getDatasetPath(deploymentMode, path_rdd3))
    val rdd4_raw = sc.textFile(Commons.getDatasetPath(deploymentMode, path_rdd4))

    // Header removal & parsing
    val rdd1 = rdd1_raw.zipWithIndex().filter(_._2 != 0).keys.flatMap(AutoveloxDetectionsParser.parseRdd1)
    val rdd2 = rdd2_raw.zipWithIndex().filter(_._2 != 0).keys.flatMap(AutoveloxDetectionsParser.parseRdd2)
    val rdd3 = rdd3_raw.zipWithIndex().filter(_._2 != 0).keys.flatMap(AutoveloxDetectionsParser.parseRdd3)
    val rdd4 = rdd4_raw.zipWithIndex().filter(_._2 != 0).keys.flatMap(AutoveloxDetectionsParser.parseRdd4)

    // Broadcast of lookup maps (rdd2 and rdd4)
    val bRdd2 = sc.broadcast(
      rdd2.map(x => (x._1, (x._4, x._8))).collectAsMap()
    )

    val bRdd4 = sc.broadcast(
      rdd4.map(x => ((x._1, x._2), (x._3, x._5))).collectAsMap()
    )

    // Shared base RDD up to step 7 (without .cache())
    val baseRecords = rdd3
      // 1. (licensePlate, (cf, name, surname, dateReg, dateChangeProp))
      .map(x => (x._8, (x._1, x._2, x._3, x._9, x._11)))
      // 2. Filter current owners (dateChangeProp == "Null")
      .filter { case (_, (_, _, _, _, dateChangeProp)) => dateChangeProp == "Null" }
      // 3. (licensePlate, (cf, name, surname, dateReg))
      .map { case (plate, (cf, name, surname, dateReg, _)) =>
        (plate, (cf, name, surname, dateReg))
      }
      // 4. Join with rdd1: (licensePlate, (idAutovelox, detectedSpeed, dateTimeDetection, paid_YN, violation_YN))
      .join(rdd1.map(x => (x._1, (x._2, x._3, x._4, x._5, x._6))))
      // 5. Remove detections prior to registration date
      .filter { case (_, ((_, _, _, dateReg), (_, _, dateTimeDetection, _, _))) =>
        dateTimeDetection > dateReg
      }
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
            (-1, -1)
          }

        ((regione, fasciaSuperamento), (plate, ownerInfo, idAutovelox, paidYN, violationYN))
      }

    // Branch A: Job2 logic with a single terminal action (.saveAsTextFile)
    baseRecords
      .filter { case ((_, fascia), _) => fascia != (-1, -1) }
      .map { case ((_, fascia), (_, (cf, _, _), _, paidYN, _)) =>
        val isPaid = if (paidYN == "Y") 1 else 0
        val bracketIdx = fascia._1 / 10
        val countsVec = Vector.tabulate(5)(i => if (i == bracketIdx) 1 else 0)
        (cf, (1, isPaid, countsVec))
      }
      .reduceByKey { (v1, v2) =>
        val summedVec = v1._3.zip(v2._3).map { case (a, b) => a + b }
        (v1._1 + v2._1, v1._2 + v2._2, summedVec)
      }
      .map { case (_, (totDetections, totPaid, countsVec)) =>
        val maxIdx = countsVec.indexOf(countsVec.max)
        val prevailingBracket = if (maxIdx < 4) (maxIdx * 10, (maxIdx + 1) * 10) else (40, 200)
        (prevailingBracket, totPaid, totDetections)
      }
      .flatMap { case (bracket, totPaid, totDetections) =>
        List(
          ((bracket, "N"), totDetections - totPaid),
          ((bracket, "Y"), totPaid)
        )
      }
      .reduceByKey(_ + _)
      .sortByKey()
      .saveAsTextFile(Commons.getDatasetPath(writeMode, path_output_job2))
  }
}