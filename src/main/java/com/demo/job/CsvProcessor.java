package com.demo.job;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class CsvProcessor {

    private static final Logger logger = LoggerFactory.getLogger(CsvProcessor.class);

    public static void main(String[] args) {

        if (args.length < 2) {
            System.err.println("Usage: CsvProcessor <input-path> <output-path>");
            System.exit(1);
        }

        String inputPath = args[0];
        String outputPath = args[1];

        logger.info("Starting CSV Processor");
        logger.info("Input Path: {}", inputPath);
        logger.info("Output Path: {}", outputPath);

        SparkSession spark = SparkSession.builder()
                .appName("csv-processor")
                .getOrCreate();

        try {

            Dataset<Row> df = spark.read()
                    .option("header", "true")
                    .option("inferSchema", "true")
                    .csv(inputPath);

            logger.info("Schema:");
            df.printSchema();

            df.show(10, false);

            // Example transformation
            String column = args.length > 2 ? args[2] : "amount";
            Dataset<Row> result = df.groupBy().sum(column);

            result.show();

            result.write()
                    .mode("overwrite")
                    .json(outputPath);

            logger.info("Job completed successfully.");

        } catch (Exception e) {
            logger.error("Job failed", e);
            System.exit(2);
        } finally {
            spark.stop();
        }
    }
}
