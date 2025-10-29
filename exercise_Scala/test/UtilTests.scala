package com.example.sparkcsv
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.scalatest.funsuite.AnyFunSuite
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions.col




class UtilTests extends AnyFunSuite {
    val spark = SparkSession.builder()
      .appName("Test de funciones")
      .master(sys.props.getOrElse("spark.master", "local[*]"))
      .getOrCreate()

    spark.sparkContext.setLogLevel("ERROR")

    //Test para funcion carga//

    val basePath = "src/main/resources/reto"
    val clientes1 = s"$basePath/clientes1.csv"
    val formato1 = "csv"
    val options1 = Map("delimiter" -> "|", "header" -> "true")

    test("Prueba Lectura - Fichero CSV con 6 registros") {
      val librerias = new Librerias(spark)
      val lectura = librerias.carga(clientes1)

      assert(lectura.count() === 6)

    }

    val facturas1 = s"$basePath/facturas1.json"
    val formato2 = "json"
    val options2 = ("inferSchema", "true")

    test("Prueba Lectura - Fichero Json con 6 registros") {
      val librerias2 = new Librerias(spark)
      val lectura2 = librerias2.carga(facturas1)

      assert(lectura2.count() === 16)
    }
    //Test para funcion de salida//

    test("Prueba escritura CSV con 16 registros") {
      val librerias1exit = new Librerias(spark)

      val dfEntrada = spark.read
        .option("inferSchema", "true")
        .json("src/main/resources/reto/facturas1.json")

      val rutaSalida = "output/resultados/df_FacturasF.csv"

      librerias1exit.salida(dfEntrada, rutaSalida)

      val dfSalida = spark.read
        .option("header", "true")
        .option("delimiter", "|")
        .csv(rutaSalida)

      assert(dfSalida.count() === 16)
    }
    // prueba de detector de limitador //
    val librerias4 = new Librerias(spark)
    val pathToCsv = "src/main/resources/reto/clientes1.csv"

    test("Prueba para funcion de detectDelimiter") {

      val delimiter = librerias4.detectDelimiter(pathToCsv)
      println(s"El delimitador detectado es: '$delimiter'")
      //assert(delimiter == "|")
      assert(delimiter.contains("|"))
    }

    //test para unir archivos//
    test("Prueba para unir archivos"){
      val utils = new Utils(spark)
      val librerias = new Librerias(spark)
      import spark.implicits._
      val df1C = librerias.carga("src/main/resources/reto/clientes1.csv")
      val df2C = librerias.carga("src/main/resources/reto/clientes2.csv")

      val dfUnion = utils.unirArchivos(Seq(df1C,df2C))
      assert(dfUnion.count()=== 12)
    }

    //test para renombrar columnas//
    test("renombrarColumnas test") {
      val utils = new Utils(spark)

      val df_renom = spark.read
        .option("header", "true")
        .option("inferSchema", "true")
        .csv(pathToCsv)

      val renombres = Map("nombre" -> "nombreCliente", "edad" -> "edadCliente")
      val dfRenombrado = utils.renombrarColumnas(df_renom, renombres)
      dfRenombrado.show()
    }

    // test para funcion addicamp //
  //aqui cree un df aparte para checar la funcion, no puedo usar los csv porque tengo que renombrar columnas y estaria usando otra funcion dentro del test
    test("test para la funcion addicamp ") {
      import spark.implicits._
      val clientes = new Clientes(spark)
      val dfTest = Seq(
        ("Juan", 15),
        ("Ana", 25),
        ("Pedro", 70)
      ).toDF("nombreCliente", "edadCliente")

      val dfClasificado = clientes.addcolumnage(dfTest, "tipoCliente")
      val resultado = dfClasificado.select("tipoCliente").as[String].collect()

      assert(resultado.contains("Menor de Edad"))
      assert(resultado.contains("Adulto"))
      assert(resultado.contains("Jubilado"))
    }
  //test para reemplazar campos//
  test("test para la funcion reemplazarCampos") {
    import spark.implicits._
    val utils = new Utils(spark)
    val dfTest2 = Seq(
      "Juan",
      "Ana",
      "Pepe"
    ).toDF("nombre")
    val reemplazo= Map("Pepe" -> "Jose")
    val dfreemplazar = utils.reemplazarCampos(dfTest2, "nombre",reemplazo)
    val nombres = dfreemplazar.select("nombre").collect().map(_.getString(0))
    assert(nombres.contains("Jose"))
    }

    //test para la funcion que elimina duplicados

  test("test para la funcion eliminarDuplicados") {
    import spark.implicits._
    val utils = new Utils(spark)
    val dfTest3 = Seq(
      "Juan",
      "Ana",
      "Ana",
      "Sofia"
    ).toDF("nombre")
    val dupp= utils.eliminarDuplicados(dfTest3)
    val dupp2 = dupp.select("nombre").collect().map(_.getString(0))
    assert(dupp2.count(_ == "Ana") == 1)
  }

  //test de funcion que filtra campos nulos
  test("test para la funcion regnulos)") {
    import spark.implicits._
    val utils = new Utils(spark)

    val dfTest4 = Seq(
      "Juan",
      "Ana",
      null,
      "null",
      "Pepe"
    ).toDF("nombre")

    val dfSinNulos = utils.regnulos(dfTest4, "nombre")
    val resultado = dfSinNulos.select("nombre").collect().map(_.getString(0))

    assert(!resultado.contains(null))
    assert(resultado.contains("null"))
  }
  //Test para funcion addicampf //
  test("test para la funcion addicampf ") {
    import spark.implicits._
    val facturas = new Facturas(spark)
    val dfTest = Seq(
      ("Juan", 15),
      ("Ana", 25),
      ("Pedro", 70)
    ).toDF("nombreCliente", "importeFactura")

    val dfClasificado = facturas.addcolumnimport(dfTest, "tipoImporte")
    val resultado = dfClasificado.select("tipoImporte").as[String].collect()

    assert(resultado.contains("Caro"))
    assert(resultado.contains("Barato"))

  }
  //test para la funcion de cambiar tipo//
  test("test para la funcion casteo ") {

    import spark.implicits._
    val utils = new Utils(spark)
    val dfTest1 = Seq(
      ("Juan", "15"),
      ("Ana", "25"),
      ("Pedro", "70")
    ).toDF("nombreCliente", "edadCliente")

    val dfcasteo = utils.cambiarTipo(dfTest1, "edadCliente", "int")
    assert(dfcasteo.schema("edadCliente").dataType.typeName === "integer")
  }

}
