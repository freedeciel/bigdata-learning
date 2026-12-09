import java.io.IOException;
import java.util.Iterator;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;

/** Computes the new centroid (average) for each cluster. */
public class KReducer extends Reducer<LongWritable, PointWritable, Text, Text> {
    @Override
    protected void reduce(LongWritable centroidId, Iterable<PointWritable> partialSums, Context context)
            throws IOException, InterruptedException {
        Iterator<PointWritable> iterator = partialSums.iterator();
        if (!iterator.hasNext()) return;
        PointWritable total = PointWritable.copy(iterator.next());
        while (iterator.hasNext()) total.sum(iterator.next());
        total.calcAverage();
        context.write(new Text(centroidId.toString()), new Text(total.toString()));
    }
}
