// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

package com.invaract.contract

import org.scalatest.funsuite.AnyFunSuite

class LocationPatternTest extends AnyFunSuite {

  private def matches(declared: String, actual: String): Boolean =
    LocationPattern.matcher(declared).getOrElse(fail(s"$declared has no placeholder"))(actual)

  test("a date placeholder matches that day and any other, and nothing that is not a date") {
    val daily = "/landing/{yyyy-MM-dd}"
    List("/landing/2026-12-31", "/landing/2027-01-01", daily).foreach(l => assert(matches(daily, l), l))
    List("/landing/2026-13-01", "/landing/2026-12-32", "/landing/2026-00-10", "/landing/20261231", "/landing/latest", "/landing/2026-12-31/x", "/landing",
      "/other/2026-12-31", "x/landing/2026-12-31").foreach(l => assert(!matches(daily, l), l))
  }

  test("each part of a date and time, padded or not") {
    assert(matches("/x/{yyyy}/{MM}/{dd}/{HH}", "/x/2026/12/31/23") && !matches("/x/{yyyy}/{MM}/{dd}/{HH}", "/x/2026/12/31/24"))
    assert(matches("/x/m={M}/d={d}/h={H}", "/x/m=1/d=9/h=0") && matches("/x/m={M}/d={d}/h={H}", "/x/m=12/d=31/h=23") &&
      matches("/x/m={M}/d={d}/h={H}", "/x/m=01/d=09/h=00"), "with a zero or without")
    List("/x/m=13/d=1/h=1", "/x/m=1/d=32/h=1", "/x/m=1/d=1/h=24", "/x/m=0/d=1/h=1", "/x/m=001/d=1/h=1", "/x/m=1/d=0/h=1").foreach(l => assert(!matches("/x/m={M}/d={d}/h={H}", l), l))
    assert(matches("/x/{yyyyMMddHHmmss}_{SSS}", "/x/20261231235959_007") && !matches("/x/{yyyyMMddHHmmss}_{SSS}", "/x/20261231236059_007"))
    assert(matches("/x/{yyyy.MM.dd}T{HH:mm}", "/x/2026.12.31T09:30") && !matches("/x/{yyyy.MM.dd}", "/x/2026-12-31"))
  }

  test("uuid, number and any stay inside one folder") {
    assert(matches("/x/{uuid}/y", "/x/123e4567-e89b-12d3-a456-426614174000/y") && !matches("/x/{uuid}/y", "/x/123e4567/y"))
    assert(matches("/x/run_{number}", "/x/run_7") && !matches("/x/run_{number}", "/x/run_") && !matches("/x/run_{number}", "/x/run_7a"))
    assert(matches("/x/{any}/y", "/x/anything at all/y") && !matches("/x/{any}/y", "/x/a/b/y") && !matches("/x/{any}/y", "/x/y"))
  }

  test("a relative location matches by its last folders, and everything else in it is text") {
    assert(matches("landing/{yyyy}", "s3://lake/landing/2026") && matches("landing/{yyyy}", "landing/2026") && !matches("landing/{yyyy}", "/mylanding/2026"))
    assert(matches("s3://b.c/x+(1)/{yyyy}", "s3://b.c/x+(1)/2026") && !matches("s3://b.c/x/{yyyy}", "s3://bxc/x/2026"))
    assert(matches("/{other}/{yyyy}", "/{other}/2026") && !matches("/{other}/{yyyy}", "/o/2026"))
  }

  test("what is a placeholder, and what is only text in braces") {
    List("/x/{yyyy-MM-dd}", "{uuid}", "a{number}b").foreach(l => assert(LocationPattern.isPattern(l), l))
    List("/x", "/x/{}", "/x/{-}", "/x/{YYYY}", "/x/{yyyy/MM}", "/x/{yyy}", "/x/{yyyy MM}", "/x/{a,b}", "/x/{yyyyx}", "{yyyy").foreach { l =>
      assert(!LocationPattern.isPattern(l) && LocationPattern.matcher(l).isEmpty, l)
    }
    assert(LocationPattern.unknownPlaceholders("/{YYYY}/{MM}/{a,b}/{YYYY}") == List("{YYYY}", "{a,b}") && LocationPattern.unknownPlaceholders("/x").isEmpty)
  }

  test("a location one run used, as every run would name it") {
    val cases = List(
      "/landing/2026-12-31" -> "/landing/{yyyy-MM-dd}",
      "/landing/20261231/orders" -> "/landing/{yyyyMMdd}/orders",
      "/landing/2026_12_31" -> "/landing/{yyyy_MM_dd}",
      "s3://lake-20261231/out/dt=2026-12-31" -> "s3://lake-20261231/out/dt={yyyy-MM-dd}",
      "/out/dt=20261231/hr=09" -> "/out/dt={yyyyMMdd}/hr={H}",
      "/out/year=2026/month=12/day=31" -> "/out/year={yyyy}/month={M}/day={d}",
      "/out/year=2026/month=1/day=2/hour=3/minute=04" -> "/out/year={yyyy}/month={M}/day={d}/hour={H}/minute={m}",
      "/out/month=2026-12" -> "/out/month={yyyy-MM}",
      "/out/202612" -> "/out/{yyyyMM}",
      "/logs/2026/12/31/23" -> "/logs/{yyyy}/{M}/{d}/{H}",
      "/logs/2026-12-31/23" -> "/logs/{yyyy-MM-dd}/{H}",
      "/logs/2026/orders" -> "/logs/{yyyy}/orders",
      "/x/orders_20261231.csv" -> "/x/orders_{yyyyMMdd}.csv",
      "/x/2026-12-31T10:20:30" -> "/x/{yyyy-MM-dd}T{HH:mm:ss}",
      "/x/2026-12-31 10%3A20%3A30" -> "/x/{yyyy-MM-dd} {HH}%3A{mm}%3A{ss}",
      "/x/2026-12-31_10-20" -> "/x/{yyyy-MM-dd}_{HH-mm}",
      "/x/20261231T102030Z" -> "/x/{yyyyMMdd}T{HHmmss}Z",
      "/x/20261231102030" -> "/x/{yyyyMMddHHmmss}",
      "/x/2026123110" -> "/x/{yyyyMMddHH}",
      "/x/manual__2026-12-31T00:00:00.123456+00:00" -> "/x/{any}__{yyyy-MM-dd}T{any}",
      "/x/123e4567-e89b-12d3-a456-426614174000/y" -> "/x/{uuid}/y",
      "/x/run_id=1767225600000" -> "/x/run_id={number}",
      "/x/application_1767225600000_0042" -> "/x/application_{number}_{number}",
      "db.orders_20261231" -> "db.orders_{yyyyMMdd}"
    )
    cases.foreach { case (used, general) =>
      assert(LocationPattern.generalize(used) == general)
      assert(matches(general, used), used)
      assert(LocationPattern.generalize(general) == general, "generalising again changes nothing")
    }
  }

  test("the other ways a run's folder is named") {
    // what one run used, what every run does, and the next run's, which must be of it
    List(
      ("/out/2026/9/30", "/out/{yyyy}/{M}/{d}", "/out/2026/10/1"),
      ("/out/year=2026/month=12/day=31", "/out/year={yyyy}/month={M}/day={d}", "/out/year=2027/month=1/day=1"),
      ("/out/2026-12-25_2026-12-31", "/out/{yyyy-MM-dd}_{yyyy-MM-dd}", "/out/2027-01-01_2027-01-07"),
      ("/out/20261225-20261231", "/out/{yyyyMMdd}-{yyyyMMdd}", "/out/20270101-20270107"),
      ("/out/2026-9-30", "/out/{yyyy-M-d}", "/out/2026-10-1"),
      ("/out/31-12-2026", "/out/{number}-{number}-{yyyy}", "/out/01-01-2027"),
      ("/out/12.31.2026", "/out/{number}.{number}.{yyyy}", "/out/1.1.2027"),
      ("/out/31Dec2026", "/out/{number}{any}{yyyy}", "/out/01Jan2027"),
      ("/out/report_DEC-2026.csv", "/out/report_{any}-{yyyy}.csv", "/out/report_JAN-2027.csv"),
      ("/out/2026-Dec-31", "/out/{yyyy}-{any}-{number}", "/out/2027-Jan-01"),
      ("/out/2026_dec", "/out/{yyyy}_{any}", "/out/2027_jan"),
      ("/out/2026/Dec/31", "/out/{yyyy}/{any}/{d}", "/out/2027/Jan/1"),
      ("/out/2026-W53", "/out/{yyyy}-W{number}", "/out/2027-W01"),
      ("/out/2026/W53", "/out/{yyyy}/W{number}", "/out/2027/W1"),
      ("/out/2026Q4", "/out/{yyyy}Q{number}", "/out/2027Q1"),
      ("/out/Q4_2026", "/out/Q{number}_{yyyy}", "/out/Q1_2027"),
      ("/out/year=2026/quarter=4", "/out/year={yyyy}/quarter={number}", "/out/year=2027/quarter=1"),
      ("lake.sales_202612", "lake.sales_{yyyyMM}", "lake.sales_202701"),
      ("/out/sales-2026-12.csv", "/out/sales-{yyyy-MM}.csv", "/out/sales-2027-01.csv"),
      ("/out/2026-12-31T00:00:00+01:00", "/out/{yyyy-MM-dd}T{HH:mm:ss}+{number}:{number}", "/out/2027-06-30T00:00:00+02:00"),
      ("/out/2026-12-31T00%3A00%2B01%3A00", "/out/{yyyy-MM-dd}T{HH}%3A{mm}%2B{number}%3A{number}", "/out/2027-06-30T00%3A00%2B02%3A00"),
      ("/out/20261231T000000-0500", "/out/{yyyyMMdd}T{HHmmss}-{number}", "/out/20270630T000000-0400"),
      ("/out/run_id=manual__2026-12-31T09:15:22.123456+00:00", "/out/run_id={any}__{yyyy-MM-dd}T{any}", "/out/run_id=scheduled__2027-01-01T00:00:00+00:00"),
      ("/out/run_1234", "/out/run_{number}", "/out/run_1235"),
      ("/out/batch_id=871/x", "/out/batch_id={number}/x", "/out/batch_id=1002/x"),
      ("/out/a94a8fe5ccb19ba61c4c0873d391e987982fbbd3", "/out/{any}", "/out/b6589fc6ab0dc82cf12099d1c2d40ab994e8410c")
    ).foreach { case (used, general, next) =>
      assert(LocationPattern.generalize(used) == general)
      assert(matches(general, used) && matches(general, next), next)
      assert(LocationPattern.generalize(next) == general, "the next run drafts the same place")
      assert(LocationPattern.generalize(general) == general)
    }
  }

  test("what is the same every run stays as it is") {
    List("/data/orders", "/data/v2/orders_12", "/data/12/31", "/data/region=eu/level=12", "/data/20269931", "/data/123456789", "/data/spark-3.5.9", "/data/2026x",
      "/data/orders2026", "/tmp/spark1234567890123", "s3://2026-12-31/x", "jdbc:postgresql://h:5432/db/orders", "/data/99999", "/data/census_2020", "/data/version=12", "/data/model_2.10.2026x", "/data/smarch_2026x", "/data/h264", "/data/deadbeef", "/data/q4",
      "/data/batches_12", "/data/2026-13-1", "/data/orders_202613", "", "/", "/a//b/", "orders", "/data/1899-12-31")
      .foreach(l => assert(LocationPattern.generalize(l) == l))
  }

  test("the validator says when braces hold no placeholder, and accepts one that does") {
    def warned(location: String) =
      ContractValidator.validate(Contract("c", ContractVersion(1, 0, 0), "active", Nil,
        List(Dataset("o", location, None, Schema(List(Field("id", "long", required = true, nullable = false))))), Nil, Map.empty))
        .issues.filter(_.path == "outputs[0].location").map(i => i.severity -> i.message.takeWhile(_ != ','))
    assert(warned("/x/{yyyy-MM-dd}/{uuid}").isEmpty && warned("/x/${ENV}/y").isEmpty)
    assert(warned("/x/{YYYY-MM-DD}") == List(ValidationSeverity.Warning -> "'{YYYY-MM-DD}' is not a placeholder Invaract knows"))
  }

  test("a name without its placeholders is what every run calls it") {
    def left(text: String) = LocationPattern.withoutPlaceholders(text)
    assert(left("orders_{yyyyMMdd}T{HHmmss}Z") == "orders" && left("orders-{yyyy-MM-dd}_eu") == "orders_eu" && left("{uuid}") == "")
    assert(left("{yyyy}T{MM}Zone") == "Zone" && left("{yyyy} Total") == " Total" && left("Total") == "Total" && left("a{x}T") == "aT")
  }
}
