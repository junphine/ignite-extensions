package de.bwaldvogel.examples.sql;


import org.apache.ignite.IgniteJdbcThinDriver;
import java.sql.*;

/**
 * This example demonstrates usage of Ignite JDBC driver.
 * <p>
 * Ignite nodes must be started in separate process using before running this example.
 */
public class SqlJdbcExample {
    /**
     * Executes example.
     *
     * @param args Command line arguments, none required.
     * @throws Exception If example execution failed.
     */
    public static void main(String[] args) throws Exception {
        print("JDBC example started.");

        IgniteJdbcThinDriver.register();

        // Open JDBC connection
        try (Connection conn = DriverManager.getConnection("jdbc:ignite:thin://127.0.0.1:10801?queryEngine=mongo&schema=SQL_PUBLIC_PERSON")) {
            print("Connected to server.");
            if(false) {
                // Create database objects.
                try (Statement stmt = conn.createStatement()) {
                    // Create reference City table based on REPLICATED template.
                    stmt.executeUpdate("CREATE TABLE city (id BIGINT PRIMARY KEY, name VARCHAR) " +
                            "WITH \"template=replicated\"");

                    // Create table based on PARTITIONED template with one backup.
                    stmt.executeUpdate("CREATE TABLE person (id BIGINT, name VARCHAR, city_id BIGINT, " +
                            "PRIMARY KEY (id, city_id)) WITH \"backups=1, affinity_key=city_id\"");

                    // Create an index.
                    stmt.executeUpdate("CREATE INDEX person_idx ON Person (city_id)");
                }

                print("Created database objects.");
            }
            if(true){
                // Populate City table with PreparedStatement.
                try (PreparedStatement stmt = conn.prepareStatement("INSERT INTO SQL_PUBLIC_CITY (id, name) VALUES (?, ?)")) {
                    stmt.setLong(1, 1L);
                    stmt.setString(2, "Forest Hill");
                    stmt.executeUpdate();

                    stmt.setLong(1, 2L);
                    stmt.setString(2, "Denver");
                    stmt.executeUpdate();

                    stmt.setLong(1, 3L);
                    stmt.setString(2, "St. Petersburg");
                    stmt.executeUpdate();
                }

                // Populate Person table with PreparedStatement.
                try (PreparedStatement stmt =
                             conn.prepareStatement("INSERT INTO SQL_PUBLIC_PERSON (id, name, city_id) values (?, ?, ?)")) {
                    stmt.setLong(1, 1L);
                    stmt.setString(2, "John Doe");
                    stmt.setLong(3, 3L);
                    stmt.executeUpdate();

                    stmt.setLong(1, 2L);
                    stmt.setString(2, "Jane Roe");
                    stmt.setLong(3, 2L);
                    stmt.executeUpdate();

                    stmt.setLong(1, 3L);
                    stmt.setString(2, "Mary Major");
                    stmt.setLong(3, 1L);
                    stmt.executeUpdate();

                    stmt.setLong(1, 4L);
                    stmt.setString(2, "Richard Miles");
                    stmt.setLong(3, 2L);
                    stmt.executeUpdate();
                }

                print("Populated data.");
            }

            // Get data.
            try (Statement stmt = conn.createStatement()) {
                try (ResultSet rs =
                    stmt.executeQuery("SELECT p.name, c.name as city_name FROM SQL_PUBLIC_PERSON p INNER JOIN SQL_PUBLIC_CITY c on c.id = p.city_id")) {
                    print("Query results:");

                    while (rs.next())
                        System.out.println(">>>    " + rs.getString(1) + ", " + rs.getString(2));
                }
            }
        }

        print("JDBC example finished.");
    }

    /**
     * Prints message.
     *
     * @param msg Message to print before all objects are printed.
     */
    private static void print(String msg) {
        System.out.println();
        System.out.println(">>> " + msg);
    }
}
