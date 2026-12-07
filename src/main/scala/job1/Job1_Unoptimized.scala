package job1

import org.apache.spark.sql.SparkSession
import utils._
import org.apache.spark.sql.SaveMode
import org.apache.spark.{HashPartitioner, SparkConf}

object Job1_Unoptimized {

  val path_to_datasets = "/dataset/big/"

  val path_rdd1 = path_to_datasets + "rdd1_Detections.csv"
  val path_rdd2 = path_to_datasets + "rdd2_InfoAutovelox.csv"
  val path_rdd3 = path_to_datasets + "rdd3_InfoOwners.csv"
  val path_rdd4 = path_to_datasets + "rdd4_SanctionsByRegion.csv"


  val path_output = "/output/job1_unoptimized"

  def main(args: Array[String]): Unit = {
    // Create a SparkConf object; the configuration settings you put here will override those given in the spark-submit
    val sparkConf = new SparkConf()
      .setAppName("Job1 Unoptimized")
//      .set("spark.executor.memory", "4g")
//      .set("spark.executor.cores", "4")
//      .set("spark.executor.instances", "2")
    val spark = SparkSession.builder().config(sparkConf).getOrCreate()

    val sqlContext = spark.sqlContext // needed to save as CSV
    import sqlContext.implicits._

    if(args.length < 1){
      println("The first parameter should indicate the deployment mode (\"local\", \"remote\", or \"sharedRemote\")")
      return
    }

    val deploymentMode = args(0)
    Commons.initializeSparkContext(deploymentMode, spark.sparkContext)
    var writeMode = deploymentMode
    if(deploymentMode == "sharedRemote"){
      writeMode = "remote"
    }

    // Initialize input
    // Loading files raw
    val rdd1_raw = spark.sparkContext.textFile(Commons.getDatasetPath(deploymentMode, path_rdd1))
    val rdd2_raw = spark.sparkContext.textFile(Commons.getDatasetPath(deploymentMode, path_rdd2))
    val rdd3_raw = spark.sparkContext.textFile(Commons.getDatasetPath(deploymentMode, path_rdd3))
    val rdd4_raw = spark.sparkContext.textFile(Commons.getDatasetPath(deploymentMode, path_rdd4))

    // Header removal
    val rdd1 = rdd1_raw.zipWithIndex().filter(_._2 != 0).keys.flatMap(AutoveloxDetectionsParser.parseRdd1)
    val rdd2 = rdd2_raw.zipWithIndex().filter(_._2 != 0).keys.flatMap(AutoveloxDetectionsParser.parseRdd2)
    val rdd3 = rdd3_raw.zipWithIndex().filter(_._2 != 0).keys.flatMap(AutoveloxDetectionsParser.parseRdd3)
    val rdd4 = rdd4_raw.zipWithIndex().filter(_._2 != 0).keys.flatMap(AutoveloxDetectionsParser.parseRdd4)

    // Job 1 - Standard version
    val results = rdd3
    // 1. map -> (licensePlate, (cf, name, surname, propLevel, dateReg))
    .map(x => (x(7), (x(0), x(1), x(2), x(9).toInt, x(8))))
    // 2. reduceByKey -> (licensePlate, (cf, name, surname, propLevel, dateReg)) - aggregated 1 single record per licensePlate
    .reduceByKey((v1, v2) => if (v1._4 > v2._4) v1 else v2)
    // 3. map -> (licensePlate, (cf, name, surname, dateReg))
    .map(x => (x._1, (x._2._1, x._2._2, x._2._3, x._2._5)))
    // 4. join (rdd1) -> (licensePlate, ((cf, name, surname, dateReg), (idAutovelox, detectedSpeed, dateTimeDetection, paid_YN, violation_YN)))
    .join(rdd1.map(x => (x(0), (x(1), x(2), x(3), x(4), x(5)))))
    // 5. filter -> remove detections related to previous owners
    .filter(x => x._2._2._3 > x._2._1._4)
    // 6. map -> ((idAutovelox, licensePlate), (NumDetections, NumViolations, List[(detectedSpeed, paid_YN)], (cf, name, surname)))
    .map { x =>
    val licensePlate = x._1
    val owner = x._2._1
    val detection = x._2._2
    val isViolation = if (detection._5 == "Y") 1 else 0
    val speedList = if (detection._2 != "Null") List((detection._2, detection._4)) else List(("None", detection._4))

    ((detection._1, licensePlate), (1, isViolation, speedList, (licensePlate, owner._1, owner._2, owner._3)))
    }
    // 7. reduceByKey -> aggregate detections and violations per (idAutovelox, licensePlate)
    .reduceByKey((v1, v2) => (v1._1 + v2._1, v1._2 + v2._2, v1._3 ++ v2._3, v1._4))
    // 8. map -> ((idAutovelox, licensePlate), (SingleSpeedCameraViolationRate, List[(detectedSpeed, paid_YN)], (licensePlate, cf, name, surname)))
    .map(x => (x._1, (x._2._2.toDouble / x._2._1, x._2._3, x._2._4)))
    // 9. [REMOVED] filter -> keep only pairs (idAutovelox, licensePlate) with violations
    // .filter(x => x._2._2.nonEmpty)
    // 10. map -> (idAutovelox, (licensePlate, (SingleSpeedCameraViolationRate, List[(detectedSpeed, paid_YN)], (licensePlate, cf, name, surname))))
    .map(x => (x._1._1, (x._1._2, x._2)))
    // 11. join (rdd2) -> join with speed camera info (Region, maxSpeed)
    .join(rdd2.map(x => (x(0), (x(3), x(7).toInt))))
    // 12. map -> calculate overspeed (velSuperamento) for each detection
    .map { x =>
        val idAutovelox = x._1
        val licensePlate = x._2._1._1
        val cameraStats = x._2._1._2
        val region = x._2._2._1
        val maxSpeed = x._2._2._2

        val overspeedList = cameraStats._2.map { case (detectedSpeed, paid_YN) =>
        val overspeed = if (detectedSpeed != "None") (detectedSpeed.toInt - maxSpeed).toString else detectedSpeed
        (overspeed, paid_YN)
        }

        (idAutovelox, (licensePlate, cameraStats._1, overspeedList, region, (cameraStats._3._2, cameraStats._3._3, cameraStats._3._4)))
    }
    // 13. map -> (Region, (licensePlate, SingleSpeedCameraViolationRate, List[(overspeedBracket, paid_YN)], (cf, name, surname)))
    .map { x =>
        val region = x._2._4
        val bracketList = x._2._3.map { case (overspeed, paid_YN) =>
        if (overspeed != "None") {
            val speedVal = overspeed.toInt
            val bracket = if (speedVal / 10 <= 3) ((speedVal / 10) * 10, (speedVal / 10 + 1) * 10) else (40, 200)
            (bracket.toString, paid_YN)
        } else {
            (overspeed, paid_YN)
        }
        }
        (region, (x._2._1, x._2._2, bracketList, x._2._5))
    }
    // 14. flatMap -> ((Region, overspeedBracket), (licensePlate, SingleSpeedCameraViolationRate, paid_YN, (cf, name, surname)))
    // Flatten the list of fines to join with rdd4
    .flatMap { x =>
        val region = x._1
        val licensePlate = x._2._1
        val violationRate = x._2._2
        val owner = x._2._4

        x._2._3.zipWithIndex.map { case ((bracket, paid_YN), index) =>
        val rate = if (index == 0) violationRate else -1.0
        ((region, bracket), (licensePlate, rate, paid_YN, owner))
        }
    }
    // 15. leftOuterJoin (rdd4) -> join with fines and demerit points table
    .leftOuterJoin(rdd4.map(x => ((x(0), x(1)), (x(2).toDouble, x(4).toInt))))
    // 16. map -> (licensePlate, (1, SingleSpeedCameraViolationRate, paid_YN, (cf, name, surname), (fine, demeritPoints)))
    .map { x =>
        val bracket = x._1._2
        val info = x._2._1
        val fineOpt = x._2._2

        val count = if (info._2 != -1.0) 1 else 0
        val rate = if (info._2 != -1.0) info._2 else 0.0
        val fineAndPoints = if (info._3 == "N" && bracket != "None") fineOpt.getOrElse((0.0, 0)) else (0.0, 0)

        (info._1, (count, rate, 0, info._4, fineAndPoints))
    }
    // 17. reduceByKey -> (licensePlate, (CameraCountWithDetection, SumSingleCameraViolationRates, 0, (cf, name, surname), (totalFine, totalDemeritPoints)))
    .reduceByKey((v1, v2) => (v1._1 + v2._1, v1._2 + v2._2, 0, v1._4, (v1._5._1 + v2._5._1, v1._5._2 + v2._5._2)))
    // 18. map -> ((cf, name, surname), (1, SingleVehicleViolationRate, fine, demeritPoints))
    .map(x => (x._2._4, (1, x._2._2 / x._2._1, x._2._5._1, x._2._5._2)))
    // 19. reduceByKey -> ((cf, name, surname), (VehicleCountWithDetection, SumSingleVehicleViolationRates, totalFine, totalDemeritPoints))
    .reduceByKey((v1, v2) => (v1._1 + v2._1, v1._2 + v2._2, v1._3 + v2._3, v1._4 + v2._4))
    // 20. map -> ((cf, name, surname), SingleOwnerViolationRate, totalFine, totalDemeritPoints)
    .map(x => (x._1, x._2._2 / x._2._1, x._2._3, x._2._4))
    .saveAsTextFile(Commons.getDatasetPath(writeMode, path_output))


  }

}