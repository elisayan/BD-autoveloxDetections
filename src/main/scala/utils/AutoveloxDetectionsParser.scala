package utils

object AutoveloxDetectionsParser {

  val commaRegex = ",(?=(?:[^\"]*\"[^\"]*\")*[^\"]*$)"
  val quotes = "\""

  /** Function to parse vehicle detection records (RDD1)
    *
    * @param line
    *   line that has to be parsed
    * @return
    *   tuple containing (licensePlate, idAutovelox, detectedSpeed,
    *   dateTimeDetection, paid_YN, violation_YN)
    */
  def parseRdd1(
      line: String
  ): Option[(String, Int, Int, String, String, String)] = {
    try {
      val fields = line.split(commaRegex)
      Some((
        fields(0).trim,
        fields(1).trim.toInt,
        fields(2).trim.toInt,
        fields(3).trim,
        fields(4).trim,
        fields(5).trim
      ))
    } catch {
      case _: Exception => None
    }
  }

  /** Function to parse autovelox information records (RDD2)
    *
    * @param line
    *   line that has to be parsed
    * @return
    *   tuple containing (idAutovelox, street, city, region, country,
    *   dateInstallation, typology, maxSpeedAllowed, lastCheckDate)
    */
  def parseRdd2(
      line: String
  ): Option[(Int, String, String, String, String, String, String, Int, String)] = {
    try {
      val fields = line.split(commaRegex)
      Some((
        fields(0).trim.toInt,
        fields(1).trim,
        fields(2).trim,
        fields(3).trim,
        fields(4).trim,
        fields(5).trim,
        fields(6).trim,
        fields(7).trim.toInt,
        fields(8).trim
      ))
    } catch {
      case _: Exception => None
    }
  }

  /** Function to parse vehicle owner information records (RDD3)
    *
    * @param line
    *   line that has to be parsed
    * @return
    *   tuple containing (cf, name, surname, gender, dateBirth, placeBirth,
    *   address, licensePlate, dateReg, propLevel, dateChangeProp,
    *   drivingLicensePoint, phone)
    */
  def parseRdd3(
      line: String
  ): Option[(String, String, String, String, String, String, String, String, String, Int, String, Int, String)] = {
    try {
      val fields = line.split(commaRegex)
      Some((
        fields(0).trim,
        fields(1).trim,
        fields(2).trim,
        fields(3).trim,
        fields(4).trim,
        fields(5).trim,
        fields(6).trim,
        fields(7).trim,
        fields(8).trim,
        fields(9).trim.toInt,
        fields(10).trim,
        fields(11).trim.toInt,
        fields(12).trim
      ))
    } catch {
      case _: Exception => None
    }
  }

  /** Function to parse regional sanction records (RDD4)
    *
    * @param line
    *   line that has to be parsed
    * @return
    *   tuple containing (region, exceedanceTier, fineAmount, tolerance,
    *   pointDeduction)
    */
  def parseRdd4(
      line: String
  ): Option[(String, (Int, Int), Double, Int, Int)] = {
    try {
      val fields = line.split(commaRegex)

      // Converts the tier string (e.g. "(0, 10)") into an integer tuple (Int, Int)
      val tierStr = fields(1).trim.replaceAll("[\\(\\)]", "")
      val tierParts = tierStr.split(",")
      val exceedanceTier =
        (tierParts(0).trim.toInt, tierParts(1).trim.toInt)

      Some((
        fields(0).trim,
        exceedanceTier,
        fields(2).trim.toDouble,
        fields(3).trim.toInt,
        fields(4).trim.toInt
      ))
    } catch {
      case _: Exception => None
    }
  }

}