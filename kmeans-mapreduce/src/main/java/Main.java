import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Date;
import java.util.List;
import java.util.Random;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.conf.Configured;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.mapreduce.lib.output.TextOutputFormat;
import org.apache.hadoop.util.Tool;
import org.apache.hadoop.util.ToolRunner;

public class Main extends Configured implements Tool {
    private static PointWritable[] initializeCentroids(Configuration conf, String input, int k)
            throws IOException {
        FileSystem fs = FileSystem.get(conf);
        List<String> rows = new ArrayList<>();
        try (BufferedReader reader = new BufferedReader(new InputStreamReader(fs.open(new Path(input))))) {
            String line;
            while ((line = reader.readLine()) != null) {
                line = line.trim();
                if (!line.isEmpty()) rows.add(line);
            }
        }
        if (rows.size() < k) throw new IllegalArgumentException("Input has fewer points than k=" + k);

        List<Integer> indexes = new ArrayList<>();
        for (int i = 0; i < rows.size(); i++) indexes.add(i);
        Collections.shuffle(indexes, new Random(1)); // Fixed seed makes this exercise reproducible.

        PointWritable[] centers = new PointWritable[k];
        for (int i = 0; i < k; i++) centers[i] = new PointWritable(rows.get(indexes.get(i)).split(","));
        return centers;
    }

    private static void putCentroidsInConfiguration(Configuration conf, PointWritable[] centers) {
        conf.setInt("k", centers.length);
        for (int i = 0; i < centers.length; i++) conf.set("C" + i, centers[i].toString());
    }

    private static PointWritable[] readNewCentroids(Configuration conf, String outputDir,
                                                     PointWritable[] oldCenters) throws IOException {
        PointWritable[] updated = new PointWritable[oldCenters.length];
        FileSystem fs = FileSystem.get(conf);
        Path directory = new Path(outputDir);
        FileStatus[] files = fs.listStatus(directory);
        for (FileStatus file : files) {
            String name = file.getPath().getName();
            if (!file.isFile() || !name.startsWith("part-r-")) continue;
            try (BufferedReader reader = new BufferedReader(new InputStreamReader(fs.open(file.getPath())))) {
                String line;
                while ((line = reader.readLine()) != null) {
                    String[] fields = line.split("\\t", 2);
                    if (fields.length != 2) continue;
                    int id = Integer.parseInt(fields[0]);
                    if (id >= 0 && id < updated.length) {
                        updated[id] = new PointWritable(fields[1].split(","));
                    }
                }
            }
        }
        // Keep the old center for an empty cluster rather than failing on a missing reducer key.
        for (int i = 0; i < updated.length; i++) {
            if (updated[i] == null) updated[i] = PointWritable.copy(oldCenters[i]);
        }
        // Do not delete iteration output: it is part of the requested iteration history.
        return updated;
    }

    private static boolean writeIterationAssignments(Configuration baseConf, String input,
                                                      String assignmentsOutput,
                                                      PointWritable[] currentCenters,
                                                      int iteration) throws Exception {
        Configuration assignmentConf = new Configuration(baseConf);
        putCentroidsInConfiguration(assignmentConf, currentCenters);
        assignmentConf.setInt("kmeans.iteration", iteration);

        Job job = Job.getInstance(assignmentConf, "K-Means iteration " + iteration + " point assignments");
        job.setJarByClass(Main.class);
        job.setMapperClass(KIterationPointsMapper.class);
        job.setReducerClass(KIterationPointsReducer.class);
        job.setMapOutputKeyClass(IntWritable.class);
        job.setMapOutputValueClass(Text.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);
        job.setOutputFormatClass(TextOutputFormat.class);
        job.setNumReduceTasks(1); // Groups rows by cluster in one readable part file.
        FileInputFormat.addInputPath(job, new Path(input));
        FileOutputFormat.setOutputPath(job, new Path(assignmentsOutput));
        return job.waitForCompletion(true);
    }

    private static void writeFinalResult(Configuration conf, String outputDir, String resultName,
                                         PointWritable[] centers) throws IOException {
        FileSystem fs = FileSystem.get(conf);
        Path result = new Path(new Path(outputDir), resultName);
        fs.mkdirs(result.getParent());
        try (FSDataOutputStream stream = fs.create(result, true);
             BufferedWriter writer = new BufferedWriter(new OutputStreamWriter(stream))) {
            for (int i = 0; i < centers.length; i++) {
                writer.write("Cluster " + i + "\t" + centers[i]);
                writer.newLine();
            }
        }
    }

    @Override
    public int run(String[] args) throws Exception {
        Configuration conf = getConf();
        String input = conf.get("in");
        String output = conf.get("out");
        String historyOutput = conf.get("historyOut");
        String resultName = conf.get("result", "result.txt");
        int k = conf.getInt("k", 4);
        int maxLoop = conf.getInt("maxloop", 50);
        int reducers = conf.getInt("NumReduceTask", 2);
        double threshold = conf.getFloat("thresh", 0.0001f);

        if (input == null || output == null) {
            System.err.println("Required options: -Din <input file path> -Dout <final result directory>");
            return 2;
        }
        if (historyOutput == null) historyOutput = output + "-iterations";
        if (k < 1 || maxLoop < 1 || reducers < 1) {
            System.err.println("k, maxloop and NumReduceTask must be positive.");
            return 2;
        }

        FileSystem fs = FileSystem.get(conf);
        Path finalOutputPath = new Path(output);
        Path historyPath = new Path(historyOutput);
        if (fs.exists(finalOutputPath)) fs.delete(finalOutputPath, true);
        if (fs.exists(historyPath)) fs.delete(historyPath, true);

        PointWritable[] centers = initializeCentroids(conf, input, k);
        System.out.println("Initial centroids (before iteration 1):");
        for (int i = 0; i < centers.length; i++) System.out.println("Cluster " + i + " -> " + centers[i]);

        long start = new Date().getTime();
        int completedIterations = 0;
        for (int iteration = 1; iteration <= maxLoop; iteration++) {
            completedIterations = iteration;
            String iterationName = String.format("iteration-%02d", iteration);
            Path iterationPath = new Path(historyPath, iterationName);
            Path assignmentPath = new Path(iterationPath, "points");
            Path centroidPath = new Path(iterationPath, "centroids");
            fs.mkdirs(iterationPath);

            // Snapshot membership using C_t, before the centroid update to C_(t+1).
            if (!writeIterationAssignments(conf, input, assignmentPath.toString(), centers, iteration)) {
                return 1;
            }
            System.out.println("Point assignments for iteration " + iteration + ": " + assignmentPath);

            // Main K-means job: assign points with C_t, aggregate them, and calculate C_(t+1).
            Configuration iterationConf = new Configuration(conf);
            putCentroidsInConfiguration(iterationConf, centers);
            Job job = Job.getInstance(iterationConf, "K-Means iteration " + iteration + " centroid update");
            job.setJarByClass(Main.class);
            job.setMapperClass(KMapper.class);
            job.setCombinerClass(KCombiner.class);
            job.setReducerClass(KReducer.class);
            job.setMapOutputKeyClass(LongWritable.class);
            job.setMapOutputValueClass(PointWritable.class);
            job.setOutputKeyClass(Text.class);
            job.setOutputValueClass(Text.class);
            job.setOutputFormatClass(TextOutputFormat.class);
            job.setNumReduceTasks(reducers);
            FileInputFormat.addInputPath(job, new Path(input));
            FileOutputFormat.setOutputPath(job, centroidPath);

            if (!job.waitForCompletion(true)) return 1;
            PointWritable[] updated = readNewCentroids(conf, centroidPath.toString(), centers);
            System.out.println("Centroids after iteration " + iteration + ":");
            for (int i = 0; i < updated.length; i++) System.out.println("Cluster " + i + " -> " + updated[i]);

            boolean converged = hasConverged(centers, updated, threshold);
            centers = updated;
            if (converged) {
                System.out.println("Converged after iteration " + iteration + ".");
                break;
            }
        }

        writeFinalResult(conf, output, resultName, centers);
        System.out.println("K-MEANS FINISHED. Iterations: " + completedIterations
                + ", time: " + (new Date().getTime() - start) + " ms");
        System.out.println("Final centroids: " + new Path(new Path(output), resultName));
        System.out.println("Per-iteration point assignments: " + historyPath);
        System.out.println("Each iteration has points/ (assignment snapshot) and centroids/ (updated centers).");
        return 0;
    }

    private static boolean hasConverged(PointWritable[] oldCenters, PointWritable[] newCenters,
                                        double threshold) {
        for (int i = 0; i < oldCenters.length; i++) {
            if (oldCenters[i].calcDistance(newCenters[i]) > threshold) return false;
        }
        return true;
    }

    public static void main(String[] args) throws Exception {
        System.exit(ToolRunner.run(new Configuration(), new Main(), args));
    }
}
