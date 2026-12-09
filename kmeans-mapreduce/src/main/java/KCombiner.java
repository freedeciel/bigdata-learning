import java.io.IOException;
import java.util.Iterator;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.mapreduce.Reducer;

/** Adds point coordinates locally before sending partial sums to reducers. */
public class KCombiner extends Reducer<LongWritable, PointWritable, LongWritable, PointWritable> {
    @Override
    protected void reduce(LongWritable centroidId, Iterable<PointWritable> points, Context context)
            throws IOException, InterruptedException {
        Iterator<PointWritable> iterator = points.iterator();
        if (!iterator.hasNext()) return;
        PointWritable sum = PointWritable.copy(iterator.next());
        while (iterator.hasNext()) sum.sum(iterator.next());
        context.write(centroidId, sum);
    }
}
