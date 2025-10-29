package com.example.sparkcsv
import org.apache.spark.sql.{DataFrame, SparkSession}

object Llamado_def {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("Uso de las funciones")
      .master(sys.props.getOrElse("spark.master", "local[*]"))
      .getOrCreate()

    spark.sparkContext.setLogLevel("ERROR")


      val librerias = new Librerias(spark)
      val clientes = new Clientes(spark)
      val facturas = new Facturas(spark)
      val utils = new Utils(spark)

      //Se cargan los csv
      val df1 = librerias.carga("src/main/resources/reto/clientes1.csv")
      val df2 = librerias.carga("src/main/resources/reto/clientes2.csv")
      val df3 = librerias.carga("src/main/resources/reto/facturas1.json")
      val df4 = librerias.carga("src/main/resources/reto/facturas2.csv")

      //Se unen los csv
      val df_Clientes = utils.unirArchivos(Seq(df1, df2))
      val df_Facturas = utils.unirArchivos(Seq(df4, df3))

      df_Clientes.show()
      df_Facturas.show()

      //Clientes

      //Se renombran las columnas Clientes
      val renomClientes = Map(
        "id" -> "idCliente",
        "nombre" -> "nombreCliente",
        "edad" -> "edadCliente"
      )
      val df_Clientes1 = utils.renombrarColumnas(df_Clientes, renomClientes)

      //Reemplazar campos
      val reemplcam = Map("Pepe" -> "Jose")
      val df_Clientes1_2 = utils.reemplazarCampos(df_Clientes1, "nombreCliente", reemplcam)

      //Crear nueva columna con tipoCliente
      val df_Clientes1_3 = clientes.addcolumnage(df_Clientes1_2, "TipoCliente")

      //Eliminar duplicados
      val df_Clientes1_4 = utils.eliminarDuplicados(df_Clientes1_3)

      df_Clientes1_4.show()

      //Se guarda
      val salida1 = new Librerias(spark)
      val df_ClientesF = salida1.salida(df_Clientes1_4, "output/resultados/df_ClientesF.csv")



      //Facturas

      // Renombrar campos
      val renomFacturas = Map(
        "cliente" -> "idCliente",
        "fecha" -> "fechaFactura",
        "id" -> "idFactura",
        "importe" -> "importeFactura",
      )
      val df_Facturas1 = utils.renombrarColumnas(df_Facturas, renomFacturas)
      //cast
      val df_Facturas1_2 = utils.cambiarTipo(df_Facturas1, "importeFactura", "int")
      //Crear nueva columna con tipoImporte
      val df_Facturas1_3 = facturas.addcolumnimport(df_Facturas1_2, "tipoImporte")
      //Filtrar por nulos
      val df_Facturas1_4 = utils.regnulos(df_Facturas1_3, "importeFactura")

      // Eliminar duplicados

      val df_Facturas1_5 = utils.eliminarDuplicados(df_Facturas1_4)
      df_Facturas1_5.show()

      //Se guarda
      val salida2 = new Librerias(spark)
      val df_FacturasF = salida2.salida(df_Facturas1_5, "output/resultados/df_FacturasF.csv")

    //Une archivos y filtra nulos

    //val df_CyF_null= facturas.unirArchivosCyF(Seq(df_Clientes,df_Facturas))
    }
}
