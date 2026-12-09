import java.io.IOException;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

/** Assigns every input point to its nearest current centroid. */
public class KMapper extends Mapper<LongWritable, Text, LongWritable, PointWritable> {
    private PointWritable[] centroids;
    private final LongWritable outputKey = new LongWritable();
    private final PointWritable inputPoint = new PointWritable();

    @Override
    protected void setup(Context context) {
        int k = context.getConfiguration().getInt("k", 4);
        centroids = new PointWritable[k];
        for (int i = 0; i < k; i++) {
            String[] values = context.getConfiguration().getStrings("C" + i);
            if (values == null) throw new IllegalStateException("Missing centroid C" + i);
            centroids[i] = new PointWritable(values);
        }
    }

    @Override
    protected void map(LongWritable key, Text value, Context context)
            throws IOException, InterruptedException {
        String line = value.toString().trim();
        if (line.isEmpty()) return;
        inputPoint.set(line.split(","));

        int nearest = 0;
        double minDistance = Double.MAX_VALUE;
        for (int i = 0; i < centroids.length; i++) {
            double distance = inputPoint.calcDistance(centroids[i]);
            if (distance < minDistance) {
                minDistance = distance;
                nearest = i;
            }
        }
        outputKey.set(nearest);
        context.write(outputKey, PointWritable.copy(inputPoint));
    }
}
