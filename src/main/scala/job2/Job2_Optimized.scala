package job2

import job1.Job1_Optimized.CachedRecord
import org.apache.spark.rdd.RDD
import utils._

object Job2_Optimized {

  val path_output = "output/job2_optimized"

  def runFromCache(rddCached: RDD[CachedRecord], writeMode: String): Unit = {
    rddCached
      // 2. Remove detections without a violation (bracket (-1, -1))
      .filter { case ((_, fascia), _) => fascia != (-1, -1) }
      // 3. map -> (cf, (1, paidFlag, 5-element Vector[Int]))
      .map { case ((_, fascia), (_, (cf, _, _), _, paidYN, _)) =>
        val isPaid = if (paidYN == "Y") 1 else 0
        val bracketIdx = fascia._1 / 10 // 0->0, 10->1, 20->2, 30->3, 40->4
        val countsVec = Vector.tabulate(5)(i => if (i == bracketIdx) 1 else 0)
        (cf, (1, isPaid, countsVec))
      }
      // 3b. reduceByKey -> aggregate per owner (cf)
      .reduceByKey { (v1, v2) =>
        val summedVec = v1._3.zip(v2._3).map { case (a, b) => a + b }
        (v1._1 + v2._1, v1._2 + v2._2, summedVec)
      }
      // 4. map -> (prevailingBracket, totalPaidFinesCount, totalDetectionsCount)
      .map { case (_, (totDetections, totPaid, countsVec)) =>
        // indexOf finds the first index with the maximum value (identical to Python's .index(max(...)))
        val maxIdx = countsVec.indexOf(countsVec.max)
        val prevailingBracket = if (maxIdx < 4) (maxIdx * 10, (maxIdx + 1) * 10) else (40, 200)
        (prevailingBracket, totPaid, totDetections)
      }
      // 5. flatMap -> [((prevailingBracket, "N"), unpaid), ((prevailingBracket, "Y"), paid)]
      .flatMap { case (bracket, totPaid, totDetections) =>
        List(
          ((bracket, "N"), totDetections - totPaid),
          ((bracket, "Y"), totPaid)
        )
      }
      // 6. reduceByKey & sortBy
      .reduceByKey(_ + _)
      .sortByKey()
      .saveAsTextFile(Commons.getDatasetPath(writeMode, path_output))
  }
}