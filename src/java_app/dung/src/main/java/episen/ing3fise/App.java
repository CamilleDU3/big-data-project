package episen.ing3fise;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;

public class App {
    public static void main(String[] args) {
        String jdbcUrl = "jdbc:postgresql://host.docker.internal:5432/dung";//System.getenv("DATABASE_URL");
        String username = "dung";//System.getenv("DATABASE_USER");
        String password = "dung";//System.getenv("DATABASE_PASSWORD");

        
        try {
            // Load the PostgreSQL JDBC driver
            Class.forName("org.postgresql.Driver");

            // Establish a connection
            try (Connection connection = DriverManager.getConnection(jdbcUrl, username, password)) {
                System.out.println("Connected to the PostgreSQL server.");

                // Sample query
                String query = "SELECT * FROM dung";
                try (PreparedStatement preparedStatement = connection.prepareStatement(query)) {
                    try (ResultSet resultSet = preparedStatement.executeQuery()) {
                        while (resultSet.next()) {
                            // Process the result set
                            String columnName = resultSet.getString("name");
                            System.out.println("Value: " + columnName);
                        }
                    }
                }
            }
        } catch (ClassNotFoundException | SQLException e) {
            e.printStackTrace();
        }
    }
}
