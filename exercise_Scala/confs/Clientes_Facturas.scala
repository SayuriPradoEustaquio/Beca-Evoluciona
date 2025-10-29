package com.example.sparkcsv
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

object Clientes_Facturas {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("Clases Clientes y Facturas con sus transformaciones")
      .master(sys.props.getOrElse("spark.master", "local[*]"))
      .getOrCreate()

    spark.sparkContext.setLogLevel("ERROR")
    spark.stop()
  }
}
    ////////////////////////////// Clases y sus transformaciones///////////////////////////


    class Clientes(spark: SparkSession) {

      // añadir nueva columna con los parametros requeridos
      def addcolumnage(df: DataFrame, columna: String): DataFrame = {
        val columnaNueva = when(col("edadCliente") < 18, "Menor de Edad")
          .when(col("edadCliente").between(18, 65), "Adulto")
          .otherwise("Jubilado")

        df.withColumn(columna, columnaNueva)
      }

    }
    class Facturas(spark: SparkSession) {


      //funcion crear campo
      def addcolumnimport(df: DataFrame, columna: String): DataFrame = {
        val columnaNueva = when(col("importeFactura") < 20, "Barato")
          .otherwise("Caro")

        df.withColumn(columna, columnaNueva)
      }


      //Union clientes y facturas, los que no estan

//      def unirArchivosCyF(lista: Seq[DataFrame], columna: String, tipo: String): DataFrame = {
//        require(lista.nonEmpty, "La lista de DataFrames no puede estar vacía")
//        lista.join(Seq[DataFrame]),col(columna),"left_anti").distinct()
//      }

    }