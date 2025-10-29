package com.example.sparkcsv
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.{SparkSession, DataFrame}



////////////////////////////////// Clase Librerias ////////////////////////////////

  class Librerias(spark: org.apache.spark.sql.SparkSession) {

    // INPUT
    //Detectar el separador
    def detectDelimiter(path: String): String = {
      val source = scala.io.Source.fromFile(path)
      val firstLine = try source.getLines().take(1).mkString finally source.close()
      if (firstLine.contains(";")) ";"
      else if (firstLine.contains("|")) "|"
      else if (firstLine.contains("\t")) "\t"
      else ","
    }

    def carga(path: String): DataFrame = {
      val rutaArchivo = path.toLowerCase


      rutaArchivo match {
        case p if p.endsWith(".csv") =>
          println(s"archivo CSV: $path")
          spark.read
            .option("header", "true")
            .option("inferSchema", "true")
            .option("sep", detectDelimiter(path))
            .csv(path)

        case p if p.endsWith(".json") =>
          println(s"archivo JSON: $path")
          spark.read
            .option("inferSchema", "true")
            .json(path)

        case p if p.endsWith(".parquet") =>
          println(s"archivo Parquet: $path")
          spark.read.parquet(path)

        case p if p.endsWith(".avro") =>
          println(s"archivo Avro: $path")
          spark.read.format("avro").load(path)

        case _ =>
          throw new IllegalArgumentException(s"extension de archivo no encontrado: $path")
      }
    }

    // OUTPUT

    def salida(df: DataFrame, path: String, mode: String = "overwrite"): Unit = {
      val rutaArchivo2 = path.toLowerCase

      rutaArchivo2 match {
        case p if p.endsWith(".csv") =>
          println(s"se guarda CSV en: $path")
          df.write
            .mode(mode)
            .option("header", "true")
            .option("delimiter", "|")
            .csv(path)

        case p if p.endsWith(".json") =>
          println(s"se guarda en JSON en: $path")
          df.write
            .mode(mode)
            .json(path)

        case p if p.endsWith(".parquet") =>
          println(s"se guarda en Parquet en: $path")
          df.write.mode(mode).parquet(path)

        case p if p.endsWith(".avro") =>
          println(s"se guarda en Avro en: $path")
          df.write
            .mode(mode)
            .format("avro")
            .save(path)

        case _ =>
          throw new IllegalArgumentException(s"no se puede escribir con la extension : $path")

          println(s"archivo se guardo en: $path\n")
      }
    }
  }



