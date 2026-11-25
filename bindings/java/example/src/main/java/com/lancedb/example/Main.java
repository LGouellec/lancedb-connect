package com.lancedb.example;

import com.lancedb.uniffi.ConnectOptions;
import com.lancedb.uniffi.Connection;
import com.lancedb.uniffi.DataType;
import com.lancedb.uniffi.Lancedb;
import com.lancedb.uniffi.SchemaField;
import com.lancedb.uniffi.Table;

import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.HashMap;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

/**
 * Quick, runnable demo of the LanceDB UniFFI Java bindings: opens (or creates) a local
 * LanceDB database under ./lancedb-data and inserts a few rows.
 *
 * Run it with: ./gradlew -p bindings/java :example:run
 */
public final class Main {
    private static <T> T await(CompletableFuture<T> future) throws Exception {
        return future.get(30, TimeUnit.SECONDS);
    }


    public static void main(String[] args) throws Exception {
        try (Connection connection = await(Lancedb.connectWithOptions("db://default", 
            new ConnectOptions(
            "b583083048a24627a7a3e6544bab26c337e0980f5d02736bdf2ab34c6f7754af",
            "us-east-1", 
            "http://localhost:10024", 
            null,new HashMap<>(),new HashMap<>(),false,null,null,null,null)))) {
                List<String> tableNames = await(connection.tableNames());
                for (String table : tableNames) {
                        System.out.println(" Table : " + table);
                }
            }
    }

    public static void main2(String[] args) throws Exception {
        Path dbPath = Paths.get(System.getProperty("user.dir"), "lancedb-data");
        System.out.println("Opening local LanceDB at " + dbPath);

        List<SchemaField> schema = List.of(
                new SchemaField("id", new DataType.Int64(), false),
                new SchemaField("title", new DataType.Utf8(), false),
                new SchemaField("vector", new DataType.Vector(4), false));

        List<String> rows = List.of(
                "{\"id\": 1, \"title\": \"first item\", \"vector\": [0.1, 0.2, 0.3, 0.4]}",
                "{\"id\": 2, \"title\": \"second item\", \"vector\": [0.2, 0.1, 0.4, 0.3]}",
                "{\"id\": 3, \"title\": \"third item\", \"vector\": [0.9, 0.8, 0.7, 0.6]}");

        try (Connection connection = await(Lancedb.connect(dbPath.toString()))) {
            try (Table table = await(connection.createTable("items", schema, rows))) {
                long count = await(table.countRows());
                System.out.println("Inserted " + count + " rows into table '" + table.name() + "'");

                System.out.println("All rows:");
                for (String row : await(table.query())) {
                    System.out.println("  " + row);
                }

                System.out.println("Nearest to [0.1, 0.2, 0.3, 0.4]:");
                List<String> nearest = await(table.vectorSearch(new float[] { 0.1f, 0.2f, 0.3f, 0.4f }));
                for (String row : nearest) {
                    System.out.println("  " + row);
                }
            }
        }

        System.out.println("Done. Database files are under " + dbPath);
    }
}
