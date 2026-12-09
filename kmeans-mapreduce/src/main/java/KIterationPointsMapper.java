import java.io.IOException;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

/**
 * Records the cluster assignment of every point for one K-means iteration.
 * The assignment is based on the centroids at the START of that iteration.
 */
public class KIterationPointsMapper extends Mapper<LongWritable, Text, IntWritable, Text> {
    private PointWritable[] centroids;
    private final PointWritable point = new PointWritable();
    private final IntWritable clusterId = new IntWritable();
    private final Text pointText = new Text();

    @Override
    protected void setup(Context context) {
        int k = context.getConfiguration().getInt("k", 4);
        centroids = new PointWritable[k];
        for (int i = 0; i < k; i++) {
            String[] values = context.getConfiguration().getStrings("C" + i);
            if (values == null) {
                throw new IllegalStateException("Missing centroid C" + i);
            }
            centroids[i] = new PointWritable(values);
        }
    }

    @Override
    protected void map(LongWritable key, Text value, Context context)
            throws IOException, InterruptedException {
        String line = value.toString().trim();
        if (line.isEmpty()) return;

        point.set(line.split(","));
        int nearest = 0;
        double minDistance = Double.MAX_VALUE;
        for (int i = 0; i < centroids.length; i++) {
            double distance = point.calcDistance(centroids[i]);
            if (distance < minDistance) {
                minDistance = distance;
                nearest = i;
            }
        }

        clusterId.set(nearest);
        pointText.set(point.toString());
        context.write(clusterId, pointText);
    }
}
