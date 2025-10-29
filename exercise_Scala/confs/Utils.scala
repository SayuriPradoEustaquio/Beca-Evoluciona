package com.example.sparkcsv
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions.{col, when}
import org.apache.spark.sql.{DataFrame, SparkSession}



///////////////////////////////////// Clase Utils ////////////////////////////////
class Utils (spark: org.apache.spark.sql.SparkSession) {
  //funcion para unir archivos

  def unirArchivos(lista: Seq[DataFrame]): DataFrame = {
    require(lista.nonEmpty, "La lista de DataFrames no puede estar vacía")
    lista.reduce(_.unionByName(_))
  }
  //funcion para cambiar nombres

  def renombrarColumnas(df: DataFrame, renombres: Map[String, String]): DataFrame = {
    renombres.foldLeft(df) { case (tempDF, (vieja, nueva)) =>
      tempDF.withColumnRenamed(vieja, nueva)
    }
  }
  //funcion para renonbrar campos
  def reemplazarCampos(df: DataFrame, columna: String, reemplazos: Map[String, String]): DataFrame = {
    val columnaNueva = reemplazos.foldLeft(col(columna)) { case (c, (viejo, nuevo)) =>
      when(col(columna) === viejo, nuevo).otherwise(c)
    }
    df.withColumn(columna, columnaNueva)
  }
  //Eliminar duplicados
  def eliminarDuplicados(df: DataFrame): DataFrame = {
    df.dropDuplicates()
  }
  //funcion para nulos
  def regnulos(df: DataFrame, columna: String): DataFrame ={
    df.filter(col(columna).isNotNull)
  }
  //Funcion para cast
  def cambiarTipo(df: DataFrame, columna: String, tipo: String): DataFrame = {
    df.withColumn(columna, col(columna).cast(tipo))
  }
}