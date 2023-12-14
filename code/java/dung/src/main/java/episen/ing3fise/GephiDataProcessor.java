/*
public class GephiDataProcessor {
    public void processData(ResultSet resultSet) {
        // Initialize Gephi environment
        ProjectController projectController = Lookup.getDefault().lookup(ProjectController.class);
        projectController.newProject();
        Workspace workspace = projectController.getCurrentWorkspace();
        GraphModel graphModel = Lookup.getDefault().lookup(GraphController.class).getModel();
        DirectedGraph directedGraph = graphModel.getDirectedGraph();

        // Process data and add nodes and edges
        try {
            while (resultSet.next()) {
                // Extract data from the result set
                String sourceNodeLabel = resultSet.getString("source_column");
                String targetNodeLabel = resultSet.getString("target_column");

                // Check if nodes already exist, if not, create them
                Node sourceNode = directedGraph.getNode(sourceNodeLabel);
                if (sourceNode == null) {
                    sourceNode = directedGraph.addNode(sourceNodeLabel);
                }

                Node targetNode = directedGraph.getNode(targetNodeLabel);
                if (targetNode == null) {
                    targetNode = directedGraph.addNode(targetNodeLabel);
                }

                // Create an edge between nodes
                Edge edge = directedGraph.addEdge("Edge " + sourceNodeLabel + "_" + targetNodeLabel, sourceNode, targetNode);
            }
        } catch (SQLException e) {
            e.printStackTrace();
        }

        // Save the project
        projectController.saveProject();

        // Open the Graph View
        PreviewController previewController = Lookup.getDefault().lookup(PreviewController.class);
        PreviewModel previewModel = previewController.getModel();
        previewController.refreshPreview();

        // Optionally, you can set additional visualization options using previewModel
    }
}
*/