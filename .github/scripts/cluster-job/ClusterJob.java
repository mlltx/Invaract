// SPDX-License-Identifier: Apache-2.0
// Copyright 2024 Invaract Contributors

import java.net.URLDecoder;
import org.apache.spark.TaskContext;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.api.java.UDF1;
import org.apache.spark.sql.types.DataTypes;

/** The job check_spark_cluster.py submits: runs each of its arguments, URL-encoded: a SQL statement, or a directory and a query
 * to write to it (write /data/out=SELECT ...). It knows nothing of Invaract. */
public final class ClusterJob {
  public static void main(String[] arguments) throws Exception {
    SparkSession spark = SparkSession.builder().getOrCreate();
    // the job's own code, which executors have to run
    spark.udf().register("cents", (UDF1<Long, Long>) amount -> amount * 100, DataTypes.LongType);
    // the same, and the first time it is asked it takes its executor down with it
    spark.udf().register("cents_after_a_crash", (UDF1<Long, Long>) amount -> {
      TaskContext task = TaskContext.get();
      if (task.partitionId() == 0 && task.attemptNumber() == 0 && task.stageAttemptNumber() == 0) Runtime.getRuntime().halt(1);
      return amount * 100;
    }, DataTypes.LongType);
    for (String argument : arguments) {
      String statement = URLDecoder.decode(argument.replace("+", "%2B"), "UTF-8");
      if (statement.startsWith("write ")) {
        int query = statement.indexOf('=');
        spark.sql(statement.substring(query + 1)).write().parquet(statement.substring("write ".length(), query));
      } else spark.sql(statement);
    }
    spark.stop();
  }
}
