package episen.ing3fise;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;

import java.io.FileWriter;
import java.io.File;

import java.util.List;
import java.util.Map;
import java.util.ArrayList;
import java.util.LinkedHashMap;


public class App {
    public static void main(String[] args) {
        String jdbcUrl = System.getenv("DATABASE_URL");
        String username = System.getenv("DATABASE_USER");
        String password = System.getenv("DATABASE_PASSWORD");

        
        try {
            // Load the PostgreSQL JDBC driver
            Class.forName("org.postgresql.Driver");

            // Establish a connection
            try (Connection connection = DriverManager.getConnection(jdbcUrl, username, password)) {
                System.out.println("Connected to the PostgreSQL server.");

                // Sample queries
                String query = "SELECT * FROM worker";
                System.out.println(query);
                try {
                    executeQueryAndSave(connection, query, "test");                       
                } catch (Exception e) {
                    System.out.println("Error while executing query : " + query);
                    e.printStackTrace();
                }
                query = "SELECT * FROM data";
                System.out.println(query);
                try {
                    executeQueryAndSave(connection, query, "data");
                } catch (Exception e) {
                    System.out.println("Error while executing query : " + query);
                    e.printStackTrace();
                }

                
                String query1 = " SELECT domaine, disciplines, AVG(salaireNetMensuelNational) AS salaireMoyen " +
                                " FROM data " +
                                //" WHERE domaine = 'Sciences humaines et sociales'" +
                                " GROUP BY domaine, disciplines " +
                                " ORDER BY salaireMoyen DESC";
                System.out.println("query 1:");
                System.out.println(query1);
                try {
                    executeQueryAndSave(connection, query1, "query1");                       
                } catch (Exception e) {
                    System.out.println("Error while executing query : " + query1);
                    e.printStackTrace();
                }

                String query2 = " SELECT secteurDisciplinaire, disciplines, SUM(partEmploisStables) AS emploisStables " +
                                " FROM data " +
                                //" WHERE disciplines = 'Autres sciences humaines et sociales' " +
                                " GROUP BY secteurDisciplinaire, disciplines " +
                                " ORDER BY emploisStables DESC";
                                
                System.out.println("query 2:");
                System.out.println(query2);
                try {
                    executeQueryAndSave(connection, query2, "query2");                       
                } catch (Exception e) {
                    System.out.println("Error while executing query : " + query2);
                    e.printStackTrace();
                }

                String query3 = " SELECT secteurDisciplinaire, disciplines, SUM(partEmploisTempsPlein) AS emploisTempsPlein " +
                                " FROM data " +
                                //" WHERE secteurDisciplinaire = 'Pluridisciplinaire sciences humaines et sociales' " +
                                " GROUP BY secteurDisciplinaire, disciplines " +
                                " ORDER BY emploisTempsPlein DESC";
         
                System.out.println("query 3:");
                System.out.println(query3);
                try {
                    executeQueryAndSave(connection, query3, "query3");
                } catch (Exception e) {
                    System.out.println("Error while executing query : " + query3);
                    e.printStackTrace();
                }

            }
        } catch (ClassNotFoundException | SQLException e) {
            e.printStackTrace();
        }
    }

    // public static void executeQueryAndSave(Connection connection, String query, String fileName) throws Exception {
    //     try (PreparedStatement preparedStatement = connection.prepareStatement(query)) {
    //         try (ResultSet resultSet = preparedStatement.executeQuery()) {
    //             ResultSetMetaData metaData = resultSet.getMetaData();
    //             int columnCount = metaData.getColumnCount();
    //             while (resultSet.next()) {
    //                 for (int i = 1; i <= columnCount; i++) {
    //                     String columnName = metaData.getColumnName(i);
    //                     String columnValue = resultSet.getString(i);
    //                     System.out.println(columnName + ": " + columnValue);
    //                 }
    //                 saveResultSetToCSV(resultSet, fileName);
    //                 System.out.println("--------");
    //                 // GephiDataProcessor gephiDataProcessor = new GephiDataProcessor();
    //                 // gephiDataProcessor.processData(resultSet);
    //             }
                
    //         }
    //     }
    // }

    // private static void saveResultSetToCSV(ResultSet resultSet, String fileName) {
    //     String filePath = "/app/java/";
    //     String fileExt = ".csv";
    //     try (FileWriter writer = new FileWriter(filePath + fileName + fileExt)) {
    //         int columnCount = resultSet.getMetaData().getColumnCount();

    //         // Write header
    //         for (int i = 1; i <= columnCount; i++) {
    //             writer.append(resultSet.getMetaData().getColumnName(i));
    //             if (i < columnCount) {
    //                 writer.append(",");
    //             }
    //         }
    //         writer.append("\n");

    //         // Write data
    //         while (resultSet.next()) {
    //             for (int i = 1; i <= columnCount; i++) {
    //                 writer.append(resultSet.getString(i));
    //                 if (i < columnCount) {
    //                     writer.append(",");
    //                 }
    //             }
    //             writer.append("\n");
    //         }

    //         System.out.println("CSV file path: " + new File(filePath + fileName + fileExt).getAbsolutePath());
    //         System.out.println("CSV file '" + filePath + fileName + fileExt + "' has been created successfully.");
    //     } catch (Exception e) {
    //         e.printStackTrace();
    //     }
    // }

    public static void executeQueryAndSave(Connection connection, String query, String fileName) throws Exception {
        try (PreparedStatement preparedStatement = connection.prepareStatement(query)) {
            try (ResultSet resultSet = preparedStatement.executeQuery()) {
                ResultSetMetaData metaData = resultSet.getMetaData();
                int columnCount = metaData.getColumnCount();
                
                // Collect data into a list
                List<Map<String, String>> dataList = new ArrayList<>();
    
                while (resultSet.next()) {
                    Map<String, String> rowData = new LinkedHashMap<>();
                    for (int i = 1; i <= columnCount; i++) {
                        String columnName = metaData.getColumnName(i);
                        String columnValue = resultSet.getString(i);
                        rowData.put(columnName, columnValue);
                    }
                    dataList.add(rowData);
                    System.out.println(rowData);
                }
    
                // Save data to CSV
                saveResultSetToCSV(dataList, metaData, fileName);
            }
        }
    }
    
    private static void saveResultSetToCSV(List<Map<String, String>> dataList, ResultSetMetaData metaData, String fileName) {
        String filePath = "/app/java/";
        String fileExt = ".csv";
        
        try (FileWriter writer = new FileWriter(filePath + fileName + fileExt)) {
            int columnCount = metaData.getColumnCount();
    
            // Write header
            for (int i = 1; i <= columnCount; i++) {
                writer.append(metaData.getColumnName(i));
                if (i < columnCount) {
                    writer.append(",");
                }
            }
            writer.append("\n");
    
            // Write data
            for (Map<String, String> rowData : dataList) {
                for (int i = 1; i <= columnCount; i++) {
                    String columnValue = rowData.get(metaData.getColumnName(i));
                    writer.append(columnValue);
                    if (i < columnCount) {
                        writer.append(",");
                    }
                }
                writer.append("\n");
            }
    
            System.out.println("CSV file path: " + new File(filePath + fileName + fileExt).getAbsolutePath());
            System.out.println("CSV file '" + filePath + fileName + fileExt + "' has been created successfully.");
        } catch (Exception e) {
            e.printStackTrace();
        }
    }
    

}
