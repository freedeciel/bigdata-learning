import java.io.IOException;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;

/** Groups the point assignments by cluster for one K-means iteration. */
public class KIterationPointsReducer extends Reducer<IntWritable, Text, Text, Text> {
    @Override
    protected void reduce(IntWritable clusterId, Iterable<Text> points, Context context)
            throws IOException, InterruptedException {
        Text clusterLabel = new Text("Cluster " + clusterId.get());
        for (Text point : points) {
            context.write(clusterLabel, new Text(point.toString()));
        }
    }
}
