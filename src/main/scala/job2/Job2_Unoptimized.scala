package job2

import org.apache.spark.sql.SparkSession
import org.apache.spark.SparkConf
import utils._

object Job2_Unoptimized {

  val path_to_datasets = "dataset/sample/"

  val path_rdd1 = path_to_datasets + "rdd1_Detections.csv"
  val path_rdd2 = path_to_datasets + "rdd2_InfoAutovelox.csv"
  val path_rdd3 = path_to_datasets + "rdd3_InfoOwners.csv"

  val path_output = "output/job2_unoptimized"

  def main(args: Array[String]): Unit = {
    val sparkConf = new SparkConf()
      .setAppName("Job2 Unoptimized")
    val spark = SparkSession.builder().config(sparkConf).getOrCreate()

    if (args.length < 1) {
      println("The first parameter should indicate the deployment mode (\"local\", \"remote\", or \"sharedRemote\")")
      return
    }

    val deploymentMode = args(0)
    Commons.initializeSparkContext(deploymentMode, spark.sparkContext)
    val writeMode = if (deploymentMode == "sharedRemote") "remote" else deploymentMode

    val sc = spark.sparkContext

    val rdd1_raw = sc.textFile(Commons.getDatasetPath(deploymentMode, path_rdd1))
    val rdd2_raw = sc.textFile(Commons.getDatasetPath(deploymentMode, path_rdd2))
    val rdd3_raw = sc.textFile(Commons.getDatasetPath(deploymentMode, path_rdd3))

    val rdd1 = rdd1_raw.zipWithIndex().filter(_._2 != 0).keys.flatMap(AutoveloxDetectionsParser.parseRdd1)
    val rdd2 = rdd2_raw.zipWithIndex().filter(_._2 != 0).keys.flatMap(AutoveloxDetectionsParser.parseRdd2)
    val rdd3 = rdd3_raw.zipWithIndex().filter(_._2 != 0).keys.flatMap(AutoveloxDetectionsParser.parseRdd3)

    rdd3
      // 1. (licensePlate, (cf, name, surname, propLevel, dateReg))
      .map(x => (x._8, (x._1, x._2, x._3, x._10, x._9)))
      // 2. ReduceByKey to keep a single record per licensePlate based on highest propLevel
      .reduceByKey { (v1, v2) =>
        if (v1._4 > v2._4) v1 else v2
      }
      // 3. (licensePlate, (cf, name, surname, dateReg))
      .map { case (plate, (cf, name, surname, _, dateReg)) =>
        (plate, (cf, name, surname, dateReg))
      }
      // 4. Join with rdd1
      .join(rdd1.map(x => (x._1, (x._2, x._3, x._4, x._5, x._6))))
      // 5. Filter out previous owners' detections and keep only violations (violation_YN == "Y")
      .filter { case (_, ((_, _, _, dateReg), (_, _, dateTimeDetection, _, violationYN))) =>
        dateTimeDetection > dateReg && violationYN == "Y"
      }
      // 6. Map to format: (idAutovelox, (detectedSpeed, paid_YN, (cf, name, surname, dateReg)))
      .map { case (_, ((cf, name, surname, dateReg), (idAutovelox, detectedSpeed, _, paidYN, _))) =>
        (idAutovelox, (detectedSpeed, paidYN, (cf, name, surname, dateReg)))
      }
      // 7. Join with rdd2
      .join(rdd2.map(x => (x._1, x._8)))
      // 8. Map to format: ((cf, name, surname, dateReg), (speedExceedance, paid_YN))
      .map { case (_, ((detectedSpeed, paidYN, ownerInfo), maxSpeed)) =>
        (ownerInfo, (detectedSpeed - maxSpeed, paidYN))
      }
      // 9. MapValues: format is (vector, isPaid, count) -> entspricht Python mapValues
      .mapValues { case (exceedance, paidYN) =>
        val tierIdx = scala.math.min(exceedance / 10, 4)
        val vector = List.tabulate(5)(index => if (index == tierIdx) 1 else 0)
        val isPaid = if (paidYN == "Y") 1 else 0
        (vector, isPaid, 1)
      }
      // 10. ReduceByKey: properly aligning (summedVector, sumPaid, sumDetections)
      .reduceByKey { (v1, v2) =>
        val summedVector = v1._1.zip(v2._1).map { case (a, b) => a + b }
        val sumPaid = v1._2 + v2._2
        val sumDetections = v1._3 + v2._3
        (summedVector, sumPaid, sumDetections)
      }
      // 11. Map to extract dominant tier, total paid fines, and total detections
      .map { case (_, (vector, totPaid, totDetections)) =>
        val maxVal = vector.max
        val dominantIndex = vector.indexOf(maxVal)
        val dominantTier: (Int, Int) = if (dominantIndex < 4) {
          (dominantIndex * 10, (dominantIndex + 1) * 10)
        } else {
          (40, 200)
        }
        (dominantTier, totPaid, totDetections)
      }
      // 12. FlatMap to split into unpaid ("N") and paid ("Y") statistics
      .flatMap { case (dominantTier, totPaid, totDetections) =>
        val unpaid = totDetections - totPaid
        List(
          ((dominantTier, "N"), unpaid),
          ((dominantTier, "Y"), totPaid)
        )
      }
      // 13. ReduceByKey for global statistics grouped by (dominantTier, paid_YN)
      .reduceByKey(_ + _)
      .sortBy(_._1)
      .saveAsTextFile(Commons.getDatasetPath(writeMode, path_output))
  }
}